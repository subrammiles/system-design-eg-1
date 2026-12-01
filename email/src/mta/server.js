// Mail Transfer Agent: real SMTP.
//
//   :25   MX / server-to-server. Other providers deliver here after looking up our MX record.
//         - only accepts mail FOR our domain (never an open relay)
//         - RCPT checks: unknown user -> 550 5.1.1, mailbox full -> 552 5.2.2
//         - after DATA: SPF + DKIM + DMARC verified during the session, so DMARC p=reject is
//           refused with 550 while the sender is still connected (their MTA bounces it)
//         - otherwise: add Received + Authentication-Results, store raw in S3, queue for the
//           delivery worker, reply "250 queued". Store-and-forward: once we say 250 the
//           message is ours to deliver.
//   :587  Submission for desktop clients (Thunderbird, Apple Mail): AUTH required, MAIL FROM
//         must be the authenticated address, then the same send path as the web API.
// Both offer STARTTLS (encryption in transit).
import { existsSync, readFileSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { SMTPServer } from 'smtp-server';
import { verifyToken } from '../shared/auth.js';
import { BlobStore } from '../shared/blobStore.js';
import { createPg, createRedis, createResolver, createS3, mailauthResolver, retry } from '../shared/clients.js';
import { config, key } from '../shared/config.js';
import { MailError, MailService } from '../shared/mailService.js';
import { domainOf, normalizeAddress } from '../domain/mail.js';
import { verifyMessage } from '../domain/mailAuth.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
const redis = createRedis();
const blobs = new BlobStore(createS3(), config.s3.bucket);
const mail = new MailService({ pool, redis, blobs, config });
const resolve = mailauthResolver(createResolver());

const tls = existsSync(config.tls.keyPath)
  ? { key: readFileSync(config.tls.keyPath), cert: readFileSync(config.tls.certPath) }
  : { hideSTARTTLS: true };

const smtpError = (code, message) => Object.assign(new Error(message), { responseCode: code });
const cleanIp = (ip) => (ip ?? '').replace(/^::ffff:/, '');

function readStream(stream) {
  return new Promise((resolveP, reject) => {
    const chunks = [];
    stream.on('data', (c) => chunks.push(c));
    stream.on('end', () => resolveP(Buffer.concat(chunks)));
    stream.on('error', reject);
  });
}

// ------------------------------------------------------------------ :25 inbound MX

const inbound = new SMTPServer({
  name: config.mtaHostname,
  banner: `${config.providerName} ESMTP ready`,
  size: config.limits.maxMessageBytes,
  authOptional: true,
  disabledCommands: ['AUTH'], // MX port: no logins here
  ...tls,

  async onConnect(session, cb) {
    // Basic abuse protection: connections per IP per minute.
    const k = key(`rate:smtp:${cleanIp(session.remoteAddress)}:${Math.floor(Date.now() / 60_000)}`);
    const n = (await redis.multi().incr(k).expire(k, 120).exec())[0][1];
    if (n > 600) return cb(smtpError(421, '4.7.0 Too many connections, slow down'));
    cb();
  },

  async onRcptTo(address, session, cb) {
    const rcpt = normalizeAddress(address.address);
    if (!rcpt) return cb(smtpError(501, '5.1.3 Bad recipient address syntax'));
    if (domainOf(rcpt) !== config.domain) return cb(smtpError(550, '5.7.1 Relaying denied')); // not an open relay
    const user = await mail.userByAddress(rcpt);
    if (!user) return cb(smtpError(550, '5.1.1 No such user here'));
    const size = Number(session.envelope?.mailFrom?.args?.SIZE ?? 0);
    if (Number(user.used_bytes) + size > Number(user.quota_bytes) || Number(user.used_bytes) >= Number(user.quota_bytes)) {
      return cb(smtpError(552, '5.2.2 Mailbox full'));
    }
    cb();
  },

  async onData(stream, session, cb) {
    try {
      const raw = await readStream(stream);
      if (stream.sizeExceeded) return cb(smtpError(552, '5.3.4 Message too big'));
      // Quota re-check now that the real size is known (clients need not send SIZE=). Must happen
      // BEFORE we answer 250: after that we'd own the message and would have to bounce it ourselves.
      const full = [];
      for (const r of session.envelope.rcptTo) {
        const u = await mail.userByAddress(normalizeAddress(r.address));
        if (!u || Number(u.used_bytes) + raw.length > Number(u.quota_bytes)) full.push(r.address);
      }
      if (full.length === session.envelope.rcptTo.length) return cb(smtpError(552, '5.2.2 Mailbox full'));
      if (full.length) session.envelope.rcptTo = session.envelope.rcptTo.filter((r) => !full.includes(r.address)); // see README: partial quota
      const ip = cleanIp(session.remoteAddress);
      const sender = session.envelope.mailFrom?.address ?? '';
      const helo = session.hostNameAppearsAs || session.clientHostname; // name given in EHLO
      const auth = await verifyMessage(raw, { ip, helo, sender, mta: config.mtaHostname, resolver: resolve });

      if (auth.action === 'reject') {
        console.log(`[mta] REJECT from ${sender} via ${ip}: spf=${auth.spf} dkim=${auth.dkim} dmarc=${auth.dmarc} (p=reject)`);
        return cb(smtpError(550, '5.7.1 Message rejected due to DMARC policy of the sender domain'));
      }
      const queueId = randomBytes(6).toString('hex').toUpperCase();
      const received = `Received: from ${helo} ([${ip}]) by ${config.mtaHostname} with ${session.secure ? 'ESMTPS' : 'ESMTP'} id ${queueId}\r\n\tfor <${session.envelope.rcptTo.map((r) => r.address).join('>, <')}>; ${new Date().toUTCString()}\r\n`;
      const stored = await blobs.putContent('raw', Buffer.concat([Buffer.from(received + auth.headers), raw]), 'message/rfc822');
      await mail.enqueueInbound({
        raw_key: stored.key,
        recipients: session.envelope.rcptTo.map((r) => normalizeAddress(r.address)),
        envelope_from: sender, client_ip: ip, helo,
        auth: { spf: auth.spf, dkim: auth.dkim, dmarc: auth.dmarc, dmarcPolicy: auth.dmarcPolicy, action: auth.action, tls: Boolean(session.secure) },
      });
      console.log(`[mta] ${queueId} accepted ${sender} -> ${session.envelope.rcptTo.map((r) => r.address).join(',')} (${ip}, spf=${auth.spf} dkim=${auth.dkim} dmarc=${auth.dmarc}${session.secure ? ', TLS' : ''})`);
      cb(null, `2.0.0 Ok: queued as ${queueId}`);
    } catch (err) {
      console.error('[mta] onData failed:', err);
      cb(smtpError(451, '4.3.0 Temporary failure, try again later')); // sender MTA will retry
    }
  },
});
inbound.on('error', (err) => console.error('[mta:25]', err.message));
inbound.listen(config.smtpPort, () => console.log(`[mta] ${config.mtaHostname} SMTP (MX) on :${config.smtpPort}`));

// ------------------------------------------------------------------ :587 submission

const submission = new SMTPServer({
  name: config.mtaHostname,
  banner: `${config.providerName} submission ready`,
  size: config.limits.maxMessageBytes,
  authMethods: ['PLAIN', 'LOGIN'],
  allowInsecureAuth: true, // demo: clients without TLS. Production: require STARTTLS / implicit TLS (465).
  ...tls,

  async onAuth(auth, session, cb) {
    const userId = verifyToken(auth.password, config.authSecret); // password = account token (app password)
    const user = userId ? await mail.userById(userId) : null;
    if (!user || user.address !== normalizeAddress(auth.username)) return cb(smtpError(535, '5.7.8 Authentication credentials invalid'));
    cb(null, { user });
  },

  onMailFrom(address, session, cb) {
    if (normalizeAddress(address.address) !== session.user.address) {
      return cb(smtpError(553, `5.7.1 Sender address must be ${session.user.address}`));
    }
    cb();
  },

  async onData(stream, session, cb) {
    try {
      const raw = await readStream(stream);
      if (stream.sizeExceeded) return cb(smtpError(552, '5.3.4 Message too big'));
      const r = await mail.submitRaw(session.user, raw, session.envelope.rcptTo.map((x) => x.address));
      cb(null, `2.0.0 Ok: queued as ${r.message_pk}`);
    } catch (err) {
      if (err instanceof MailError) return cb(smtpError(err.status >= 500 ? err.status : 550, `5.7.1 ${err.message}`));
      console.error('[mta:587]', err);
      cb(smtpError(451, '4.3.0 Temporary failure'));
    }
  },
});
submission.on('error', (err) => console.error('[mta:587]', err.message));
submission.listen(config.submissionPort, () => console.log(`[mta] submission on :${config.submissionPort}`));
