// Scheduler: three background jobs.
//
// 1. RELEASE delayed deliveries (quiet hours, retry backoff) whose time has come. They wait in
//    the sorted set `delayed` (score = due time in ms). One Lua script moves due members to their
//    lane stream atomically, so several schedulers can run without delivering anything twice.
// 2. FAN OUT campaigns: walk the segment 500 users at a time (keyset pagination) and create one
//    request per user with the key `campaign:{id}:{user}`. If the scheduler crashes halfway, the
//    redelivered job starts over and the idempotency keys skip everyone already done.
// 3. SWEEP lost work: a delivery that is 'queued' with no stream entry (crash between the DB commit
//    and the XADD) or overdue in the delayed set is re-enqueued. Workers' conditional claim makes
//    an extra stream entry harmless.
import { config, createPg, createRedis, retry } from '../shared/clients.js';
import { createNotifications, enqueue } from '../shared/notify.js';

const pg = createPg();
const redis = createRedis();
const reader = createRedis(); // blocking XREADGROUP gets its own connection
await retry('postgres', () => pg.query('SELECT 1'));

redis.defineCommand('releaseDue', {
  numberOfKeys: 1,
  lua: `
    local t = redis.call('TIME')
    local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
    local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 500)
    for _, m in ipairs(due) do
      redis.call('ZREM', KEYS[1], m)
      local id, channel, lane = string.match(m, '([^|]+)|([^|]+)|([^|]+)')
      redis.call('XADD', 'q:' .. channel .. ':' .. lane, '*', 'id', id)
    end
    return #due`,
});

async function releaseLoop() {
  for (;;) {
    const n = await redis.releaseDue('delayed');
    if (n < 500) await new Promise((r) => setTimeout(r, 200));
  }
}

async function fanOut(campaignId) {
  const { rows: [c] } = await pg.query('SELECT * FROM campaigns WHERE id = $1', [campaignId]);
  const { rows: [template] } = await pg.query('SELECT * FROM templates WHERE name = $1', [c.template]);
  let last = '';
  let total = 0;
  const t0 = Date.now();
  for (;;) {
    const { rows: users } = await pg.query('SELECT * FROM users WHERE tags @> ARRAY[$1] AND id > $2 ORDER BY id LIMIT 500', [c.tag, last]);
    if (!users.length) break;
    await createNotifications(pg, redis, { users, template, data: c.data, keyFor: (u) => `campaign:${c.id}:${u.id}`, campaignId: c.id });
    total += users.length;
    last = users.at(-1).id;
    await pg.query('UPDATE campaigns SET recipients = $2 WHERE id = $1', [c.id, total]);
  }
  await pg.query("UPDATE campaigns SET status = 'fanned-out', recipients = $2 WHERE id = $1", [c.id, total]);
  console.log(`[scheduler] campaign ${c.id}: ${total} recipients fanned out in ${Date.now() - t0} ms`);
}

async function campaignLoop() {
  try { await reader.xgroup('CREATE', 'campaigns', 'scheduler', '0', 'MKSTREAM'); } catch (err) { if (!String(err.message).includes('BUSYGROUP')) throw err; }
  for (;;) {
    // '0' first: our own pending jobs (we crashed mid-fan-out), then '>' for new ones.
    for (const from of ['0', '>']) {
      const res = await reader.xreadgroup('GROUP', 'scheduler', 'scheduler', 'COUNT', 1, ...(from === '>' ? ['BLOCK', 1000] : []), 'STREAMS', 'campaigns', from);
      for (const [entryId, fields] of res?.[0]?.[1] ?? []) {
        await fanOut(fields[fields.indexOf('id') + 1]);
        await reader.xack('campaigns', 'scheduler', entryId);
      }
    }
  }
}

async function sweepLoop() {
  for (;;) {
    await new Promise((r) => setTimeout(r, 10_000));
    const { rows } = await pg.query(
      `UPDATE deliveries SET updated_at = now()
       WHERE (status = 'queued' AND updated_at < now() - interval '2 minutes')
          OR (status IN ('scheduled', 'retrying') AND deliver_at < now() - interval '1 minute' AND updated_at < now() - interval '1 minute')
       RETURNING id, channel, lane`,
    );
    if (rows.length) {
      await enqueue(redis, rows.map((r) => ({ ...r, status: 'queued' })));
      console.log(`[scheduler] sweeper re-enqueued ${rows.length} lost deliveries`);
    }
  }
}

for (const [name, loop] of Object.entries({ releaseLoop, campaignLoop, sweepLoop })) {
  loop().catch((err) => { console.error(`[scheduler] ${name} crashed`, err); process.exit(1); });
}
console.log(`[scheduler] running (retry base ${config.retryBaseMs} ms)`);
