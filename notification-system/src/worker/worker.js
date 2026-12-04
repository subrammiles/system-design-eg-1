// Channel worker. For each channel (email, sms, push, inapp) it consumes three lane streams:
//
//   q:{channel}:critical   password resets, OTPs              always read first
//   q:{channel}:normal     order updates
//   q:{channel}:bulk       marketing campaigns                only when the lanes above are empty
//
// Per delivery:  claim (conditional UPDATE) -> pick a provider (skip open circuits) -> send with
// the delivery id as Idempotency-Key -> sent | retry with backoff | dead-letter after MAX_ATTEMPTS.
//
// Two kinds of failure:
//   rejected  (5xx, connection refused): the provider did NOT send it -> fail over to the next provider now
//   ambiguous (timeout): it MAY have sent it -> retry the SAME provider later; it deduplicates on the key.
//             Failing over would risk the user getting the message twice.
import express from 'express';
import { config, createPg, createRedis, retry } from '../shared/clients.js';
import { isOpen, recordFailure, recordSuccess } from '../shared/circuit.js';
import { CHANNELS, LANES, backoffMs } from '../shared/plan.js';
import { enqueue } from '../shared/notify.js';

const PROVIDERS = { email: ['email-a', 'email-b'], sms: ['sms-a', 'sms-b'], push: ['push-a'] };
const GROUP = 'workers';
const BATCH = 20;
const ME = config.instance;

const pg = createPg();
const redis = createRedis();
await retry('postgres', () => pg.query('SELECT 1'));

async function send(provider, d) {
  let res;
  try {
    res = await fetch(`${config.providersUrl}/send/${provider}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'Idempotency-Key': d.id },
      body: JSON.stringify({ to: d.address, subject: d.subject, body: d.body }),
      signal: AbortSignal.timeout(config.providerTimeoutMs),
    });
  } catch (err) {
    const e = new Error(err.name === 'TimeoutError' ? `timeout after ${config.providerTimeoutMs} ms` : err.message);
    e.ambiguous = err.name === 'TimeoutError';
    throw e;
  }
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

async function handle(channel, id) {
  // Claim: only one worker can move a delivery to 'sending'. A duplicate stream entry finds
  // nothing to claim. A delivery stuck in 'sending' for 30 s (its worker died) can be reclaimed.
  const { rows: [d] } = await pg.query(
    `UPDATE deliveries SET status = 'sending', attempts = attempts + 1, updated_at = now()
     WHERE id = $1 AND (status IN ('queued', 'scheduled', 'retrying')
                        OR (status = 'sending' AND updated_at < now() - interval '30 seconds'))
     RETURNING *`,
    [id],
  );
  if (!d) return;

  if (channel === 'inapp') {
    await pg.query('INSERT INTO inbox (delivery_id, user_id, title, body) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING', [d.id, d.user_id, d.subject, d.body]);
    await redis.publish(`inbox:${d.user_id}`, JSON.stringify({ id: d.id, title: d.subject, body: d.body }));
    return markSent(d, 'inapp');
  }

  const candidates = d.sticky_provider ? [d.sticky_provider] : PROVIDERS[channel];
  const errors = [];
  let sticky = null;
  for (const provider of candidates) {
    if (!d.sticky_provider && await isOpen(redis, provider)) { errors.push(`${provider}: circuit open`); continue; }
    try {
      await send(provider, d);
      await recordSuccess(redis, provider);
      return markSent(d, provider, errors);
    } catch (err) {
      await recordFailure(redis, provider);
      errors.push(`${provider}: ${err.message}`);
      if (err.ambiguous) { sticky = provider; break; }
    }
  }
  return retryOrDeadLetter(d, errors.join('; '), sticky);
}

async function markSent(d, provider, errors = []) {
  await pg.query(
    `UPDATE deliveries SET status = 'sent', provider = $2, sent_at = now(), updated_at = now(),
       last_error = COALESCE($3, last_error) WHERE id = $1`,
    [d.id, provider, errors.length ? errors.join('; ') : null],
  );
}

async function retryOrDeadLetter(d, error, sticky) {
  if (d.attempts >= config.maxAttempts) {
    await pg.query(`UPDATE deliveries SET status = 'failed', last_error = $2, updated_at = now() WHERE id = $1`, [d.id, error]);
    console.log(`[${ME}] ${d.channel} ${d.id} dead-lettered after ${d.attempts} attempts: ${error}`);
    return;
  }
  const deliverAt = new Date(Date.now() + backoffMs(d.attempts, config.retryBaseMs));
  await pg.query(
    `UPDATE deliveries SET status = 'retrying', last_error = $2, sticky_provider = COALESCE($3, sticky_provider),
       deliver_at = $4, updated_at = now() WHERE id = $1`,
    [d.id, error, sticky, deliverAt],
  );
  await enqueue(redis, [{ ...d, status: 'retrying', deliverAt }]);
}

/** One consumer loop per channel, on its own connection (XREADGROUP BLOCK holds it). */
async function consume(channel) {
  const conn = createRedis();
  const streams = LANES.map((lane) => `q:${channel}:${lane}`);
  for (const s of streams) {
    try { await conn.xgroup('CREATE', s, GROUP, '0', 'MKSTREAM'); } catch (err) { if (!String(err.message).includes('BUSYGROUP')) throw err; }
  }
  const run = async (stream, entries) => {
    const done = [];
    await Promise.all(entries.map(async ([entryId, fields]) => {
      try { await handle(channel, fields[fields.indexOf('id') + 1]); done.push(entryId); } catch (err) {
        console.error(`[${ME}] ${stream} ${entryId}: ${err.message} (left pending, will be reclaimed)`);
      }
    }));
    if (done.length) await conn.xack(stream, GROUP, ...done);
  };
  let lastReclaim = 0;
  for (;;) {
    // Crash recovery: take over entries another worker read but never acknowledged.
    if (Date.now() - lastReclaim > 10_000) {
      lastReclaim = Date.now();
      for (const s of streams) {
        const [, entries] = await conn.xautoclaim(s, GROUP, ME, 30_000, '0-0', 'COUNT', 100);
        if (entries.length) await run(s, entries.filter((e) => e[1]));
      }
    }
    // Strict priority: a non-blocking read lane by lane, highest first...
    let batch = null;
    for (const s of streams) {
      batch = await conn.xreadgroup('GROUP', GROUP, ME, 'COUNT', BATCH, 'STREAMS', s, '>');
      if (batch) break;
    }
    // ...and when all lanes are empty, block on all three until something arrives.
    batch ??= await conn.xreadgroup('GROUP', GROUP, ME, 'COUNT', BATCH, 'BLOCK', 1000, 'STREAMS', ...streams, ...streams.map(() => '>'));
    if (!batch) continue;
    batch.sort((a, b) => streams.indexOf(a[0]) - streams.indexOf(b[0]));
    for (const [stream, entries] of batch) await run(stream, entries);
  }
}

for (const channel of CHANNELS) consume(channel).catch((err) => { console.error(`[${ME}] ${channel} loop crashed`, err); process.exit(1); });

// Tiny health endpoint so compose / the demo can see the worker is up.
express().get('/health', (_req, res) => res.json({ status: 'ok', instance: ME })).listen(config.port);
console.log(`[${ME}] consuming ${CHANNELS.join(', ')} (lanes: ${LANES.join(' > ')})`);
