// Background worker: three loops.
//
//   1. inbound   Redis Stream -> MailService.deliverInbound (at-least-once, idempotent)
//   2. index     Redis Stream -> weighted full-text index (subject > sender > body > attachment names)
//   3. outbound  the MTA's sending side. deliveries table polled with FOR UPDATE SKIP LOCKED:
//                MX lookup -> SMTP to the recipient's mail server (opportunistic STARTTLS)
//                250        -> DELIVERED
//                5xx        -> BOUNCED now (non-delivery report to our sender)
//                4xx / net  -> DEFERRED, retry with exponential backoff; give up after N attempts
import nodemailer from 'nodemailer';
import { BlobStore } from '../shared/blobStore.js';
import { createPg, createRedis, createResolver, createS3, retry, sleep } from '../shared/clients.js';
import { config, key } from '../shared/config.js';
import { MailService } from '../shared/mailService.js';
import { classifySmtpError, nextAttemptDelay } from '../domain/mail.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const blobs = new BlobStore(createS3(), config.s3.bucket);
const mail = new MailService({ pool, redis, blobs, config });
const resolver = createResolver();
const consumer = `worker-${process.pid}`;

// ------------------------------------------------------------------ generic reliable stream consumer

async function consume(stream, group, handler) {
  // Each consumer gets its OWN connection: XREADGROUP BLOCK holds a connection for up to 2 s and
  // every other command sent on it would queue behind (two loops would stall each other).
  const reader = createRedis(`redis-${group}`);
  try {
    await reader.xgroup('CREATE', stream, group, '0', 'MKSTREAM');
  } catch (err) {
    if (!String(err.message).includes('BUSYGROUP')) throw err;
  }
  const handle = async (entries) => {
    for (const [id, fields] of entries) {
      if (!fields) continue;
      try {
        await handler(fields);
        await redis.xack(stream, group, id);
      } catch (err) {
        const n = await redis.incr(`${stream}:attempts:${id}`);
        console.error(`[${group}] ${id} failed (attempt ${n}):`, err.message);
        if (n >= 5) {
          await redis.xadd(`${stream}:dlq`, '*', 'id', id, 'error', err.message, ...fields);
          await redis.xack(stream, group, id);
        }
      }
    }
  };
  let lastReclaim = 0;
  for (;;) {
    try {
      if (Date.now() - lastReclaim > 15_000) {
        lastReclaim = Date.now();
        const [, stale] = await reader.xautoclaim(stream, group, consumer, 30_000, '0-0', 'COUNT', 20);
        if (stale?.length) await handle(stale);
      }
      const res = await reader.xreadgroup('GROUP', group, consumer, 'COUNT', 20, 'BLOCK', 2000, 'STREAMS', stream, '>');
      if (res) await handle(res[0][1]);
    } catch (err) {
      console.error(`[${group}] loop:`, err.message);
      await sleep(1000);
    }
  }
}

// ------------------------------------------------------------------ 1. inbound delivery

consume(key('inbound'), 'deliverers', async (fields) => {
  const job = JSON.parse(fields[fields.indexOf('data') + 1]);
  const r = await mail.deliverInbound(job);
  console.log(`[inbound] ${job.envelope_from || '<>'} -> delivered=${r.delivered.join(',') || '-'}${r.spam.length ? ` spam=${r.spam.join(',')}` : ''}${r.duplicates.length ? ` dup=${r.duplicates.join(',')}` : ''}${r.failed.length ? ` failed=${r.failed.map((f) => f.recipient).join(',')}` : ''}`);
});

// ------------------------------------------------------------------ 2. search indexing (async pipeline)

consume(key('index'), 'indexers', async (fields) => {
  const pk = Number(fields[fields.indexOf('message_pk') + 1]);
  await pool.query(
    `UPDATE messages m SET search_vector =
        setweight(to_tsvector('simple', coalesce(m.subject, '')), 'A') ||
        setweight(to_tsvector('simple', coalesce(m.from_name, '') || ' ' || m.from_address || ' ' || array_to_string(m.to_addresses, ' ')), 'B') ||
        setweight(to_tsvector('english', coalesce(m.body_text, '')), 'C') ||
        setweight(to_tsvector('simple', coalesce((SELECT string_agg(filename, ' ') FROM attachments a WHERE a.message_pk = m.message_pk), '')), 'D'),
        indexed_at = now()
      WHERE message_pk = $1`, [pk]);
});

// ------------------------------------------------------------------ 3. outbound MTA

async function mxHosts(domain) {
  try {
    const mx = await resolver.resolveMx(domain);
    if (mx.length) return mx.sort((a, b) => a.priority - b.priority).map((m) => m.exchange);
  } catch (err) {
    if (err.code === 'ENOTFOUND') throw Object.assign(new Error(`domain ${domain} does not exist`), { code: 'ENOTFOUND' });
    if (err.code !== 'ENODATA') throw err; // SERVFAIL / timeout: temporary
  }
  return [domain]; // RFC 5321: no MX -> try the domain's own A record
}

async function smtpSend(domain, envelopeFrom, rcpts, raw) {
  const hosts = await mxHosts(domain);
  let lastErr;
  for (const host of hosts) {
    let ip;
    try {
      [ip] = await resolver.resolve4(host);
    } catch (err) {
      lastErr = Object.assign(new Error(`cannot resolve MX host ${host}: ${err.code}`), { code: err.code === 'ENOTFOUND' && hosts.length === 1 && host === domain ? 'ENOTFOUND' : 'EMXRESOLVE' });
      continue;
    }
    const transport = nodemailer.createTransport({
      host: ip, port: 25, secure: false, name: config.mtaHostname,
      tls: { rejectUnauthorized: false, servername: host }, // opportunistic STARTTLS (MTA-STS/DANE would enforce)
      connectionTimeout: config.delivery.timeoutMs, greetingTimeout: config.delivery.timeoutMs, socketTimeout: config.delivery.timeoutMs * 3,
    });
    try {
      // size -> ESMTP SIZE=...: the receiver can refuse (e.g. mailbox full) before we send the body.
      const info = await transport.sendMail({ envelope: { from: envelopeFrom, to: rcpts, size: raw.length }, raw });
      return { host, info };
    } catch (err) {
      err.mxHost = host;
      if (err.responseCode) throw err; // the server answered: don't try a lower-priority MX
      lastErr = err; // connection-level failure: try the next MX
    } finally {
      transport.close();
    }
  }
  throw lastErr;
}

async function settle(d, outcome) {
  if (outcome.ok) {
    await pool.query(`UPDATE deliveries SET status = 'DELIVERED', delivered_at = now(), mx_host = $2, last_response = $3, locked_at = NULL WHERE delivery_id = $1`,
      [d.delivery_id, outcome.host, outcome.response]);
    console.log(`[outbound] DELIVERED ${d.recipient} via ${outcome.host} (attempt ${d.attempts}): ${outcome.response}`);
    return;
  }
  const kind = outcome.kind;
  if (kind === 'temporary' && d.attempts < config.delivery.maxAttempts) {
    const delay = nextAttemptDelay(d.attempts, config.delivery.retryBaseMs);
    await pool.query(`UPDATE deliveries SET status = 'DEFERRED', next_attempt_at = now() + ($2 || ' milliseconds')::interval, mx_host = $3, last_response = $4, locked_at = NULL WHERE delivery_id = $1`,
      [d.delivery_id, String(delay), outcome.host ?? null, outcome.response]);
    console.log(`[outbound] DEFERRED ${d.recipient} (attempt ${d.attempts}/${config.delivery.maxAttempts}, retry in ${Math.round(delay / 1000)}s): ${outcome.response}`);
    return;
  }
  const reason = kind === 'temporary' ? `${outcome.response} (gave up after ${d.attempts} attempts)` : outcome.response;
  await pool.query(`UPDATE deliveries SET status = 'BOUNCED', mx_host = $2, last_response = $3, locked_at = NULL WHERE delivery_id = $1`,
    [d.delivery_id, outcome.host ?? null, reason]);
  console.log(`[outbound] BOUNCED ${d.recipient}: ${reason}`);
  await mail.bounce(d.sender_user_id, d.recipient, reason, d.subject, d.attempts);
}

async function outboundTick() {
  // Claim due work. SKIP LOCKED: many workers, no double-sending. Stale SENDING (crashed worker) is re-claimed.
  const { rows } = await pool.query(
    `UPDATE deliveries d SET status = 'SENDING', locked_at = now(), attempts = attempts + 1
       FROM messages m
      WHERE d.message_pk = m.message_pk AND d.delivery_id IN (
        SELECT delivery_id FROM deliveries
         WHERE (status IN ('QUEUED', 'DEFERRED') AND next_attempt_at <= now())
            OR (status = 'SENDING' AND locked_at < now() - interval '5 minutes')
         ORDER BY next_attempt_at LIMIT 20 FOR UPDATE SKIP LOCKED)
      RETURNING d.*, m.raw_key, m.subject`);
  if (!rows.length) return 0;

  // One SMTP session per (message, recipient domain), with all that domain's recipients.
  const groups = new Map();
  for (const d of rows) {
    const k = `${d.message_pk}|${d.domain}|${d.envelope_from}`;
    if (!groups.has(k)) groups.set(k, []);
    groups.get(k).push(d);
  }
  await Promise.all([...groups.values()].map(async (ds) => {
    const raw = await blobs.get(ds[0].raw_key);
    try {
      const { host, info } = await smtpSend(ds[0].domain, ds[0].envelope_from, ds.map((d) => d.recipient), raw);
      const rejected = new Map((info.rejectedErrors ?? []).map((e) => [String(e.recipient).toLowerCase(), e]));
      for (const d of ds) {
        const e = rejected.get(d.recipient);
        if (e) await settle(d, { ok: false, kind: classifySmtpError(e), host, response: e.response ?? e.message });
        else await settle(d, { ok: true, host, response: info.response });
      }
    } catch (err) {
      const perRcpt = new Map((err.rejectedErrors ?? []).map((e) => [String(e.recipient).toLowerCase(), e]));
      for (const d of ds) {
        const e = perRcpt.get(d.recipient) ?? err;
        await settle(d, { ok: false, kind: classifySmtpError(e), host: err.mxHost, response: e.response ?? `${e.code ?? 'ERROR'}: ${e.message}` });
      }
    }
  }));
  return rows.length;
}

(async () => {
  console.log(`[worker] ${config.domain}: inbound, index, outbound loops running`);
  for (;;) {
    try {
      const n = await outboundTick();
      if (!n) await sleep(500);
    } catch (err) {
      console.error('[outbound] tick failed:', err.message);
      await sleep(1000);
    }
  }
})();
