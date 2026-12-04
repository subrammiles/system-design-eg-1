// Creating notifications: used by the API (one user) and by the campaign fan-out (500 users at a time).
//
//   BEGIN
//     INSERT requests ... ON CONFLICT (idempotency_key) DO NOTHING    <- duplicates stop here
//     plan each channel (preferences, quiet hours), apply the marketing frequency cap
//     INSERT deliveries
//   COMMIT
//   enqueue: XADD q:{channel}:{lane}  (or ZADD delayed, for quiet hours)
//
// The enqueue happens after the commit, so a crash in between leaves rows in 'queued' that no
// stream entry points to. The scheduler's sweeper finds and re-enqueues them (outbox pattern,
// with the deliveries table as the outbox). Workers claim a delivery with a conditional UPDATE,
// so a duplicate stream entry is harmless.
import { createHash, randomUUID } from 'node:crypto';
import { config } from './clients.js';
import { planDeliveries } from './plan.js';

const hashOf = (template, data) => createHash('sha256').update(JSON.stringify([template, data ?? {}])).digest('hex');

export async function createNotifications(pg, redis, { users, template, data = {}, keyFor, campaignId = null, now = new Date() }) {
  const hash = hashOf(template.name, data);
  const keys = users.map(keyFor);
  const client = await pg.connect();
  let created;
  let existing;
  try {
    await client.query('BEGIN');
    const { rows: inserted } = await client.query(
      `INSERT INTO requests (id, idempotency_key, request_hash, user_id, template, campaign_id)
       SELECT gen_random_uuid(), k, $3, u, $4, $5 FROM unnest($1::text[], $2::text[]) AS t(k, u)
       ON CONFLICT (idempotency_key) DO NOTHING
       RETURNING id, idempotency_key, user_id`,
      [keys, users.map((u) => u.id), hash, template.name, campaignId],
    );
    const isNew = new Map(inserted.map((r) => [r.idempotency_key, r]));
    const fresh = users.filter((u, i) => isNew.has(keys[i]));
    ({ rows: existing } = await client.query(
      'SELECT id, idempotency_key, request_hash FROM requests WHERE idempotency_key = ANY($1) AND NOT (idempotency_key = ANY($2))',
      [keys, [...isNew.keys()]],
    ));

    // Plan every channel of every new request.
    const { rows: prefRows } = await client.query('SELECT * FROM preferences WHERE user_id = ANY($1)', [fresh.map((u) => u.id)]);
    const prefs = new Map();
    for (const p of prefRows) {
      if (!prefs.has(p.user_id)) prefs.set(p.user_id, new Map());
      prefs.get(p.user_id).set(`${p.channel}:${p.category}`, p.enabled);
    }
    const planned = fresh.map((user) => ({
      user,
      requestId: isNew.get(keyFor(user)).id,
      deliveries: planDeliveries({ user, template, prefs: prefs.get(user.id), data, now }).map((d) => ({ ...d, id: randomUUID() })),
    }));

    // Marketing frequency cap: one shared counter per user per day (Redis INCR is atomic).
    if (template.category === 'marketing') {
      const capped = planned.filter((p) => p.deliveries.some((d) => d.status !== 'skipped'));
      const day = now.toISOString().slice(0, 10);
      const pipe = redis.pipeline();
      for (const p of capped) pipe.incr(`cap:${p.user.id}:${day}`).expire(`cap:${p.user.id}:${day}`, 2 * 86400);
      const res = capped.length ? await pipe.exec() : [];
      capped.forEach((p, i) => {
        const count = res[i * 2][1];
        if (count > config.marketingDailyCap) {
          for (const d of p.deliveries) if (d.status !== 'skipped') Object.assign(d, { status: 'skipped', reason: `frequency cap (${config.marketingDailyCap}/day)`, deliverAt: null });
        }
      });
    }

    const all = planned.flatMap((p) => p.deliveries.map((d) => ({ ...d, requestId: p.requestId, userId: p.user.id })));
    if (all.length) {
      const col = (f) => all.map(f);
      await client.query(
        `INSERT INTO deliveries (id, request_id, user_id, channel, category, lane, address, subject, body, status, reason, deliver_at)
         SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::timestamptz[])`,
        [col((d) => d.id), col((d) => d.requestId), col((d) => d.userId), col((d) => d.channel), col((d) => d.category), col((d) => d.lane),
          col((d) => d.address), col((d) => d.subject), col((d) => d.body), col((d) => d.status), col((d) => d.reason), col((d) => d.deliverAt?.toISOString() ?? null)],
      );
    }
    await client.query('COMMIT');
    created = planned;
    await enqueue(redis, all);
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }

  return [
    ...created.map((p) => ({
      requestId: p.requestId, userId: p.user.id, duplicate: false,
      deliveries: p.deliveries.map(({ id, channel, status, reason, deliverAt }) => ({ id, channel, status, reason, deliverAt })),
    })),
    ...existing.map((e) => ({ requestId: e.id, duplicate: true, conflict: e.request_hash !== hash })),
  ];
}

/** Put deliveries on their lane's stream, or in the delayed set if they must wait. */
export async function enqueue(redis, deliveries) {
  const pipe = redis.pipeline();
  let n = 0;
  for (const d of deliveries) {
    if (d.status === 'queued') pipe.xadd(`q:${d.channel}:${d.lane}`, '*', 'id', d.id);
    else if (d.status === 'scheduled' || d.status === 'retrying') pipe.zadd('delayed', new Date(d.deliverAt ?? d.deliver_at).getTime(), `${d.id}|${d.channel}|${d.lane}`);
    else continue;
    n++;
  }
  if (n) await pipe.exec();
}
