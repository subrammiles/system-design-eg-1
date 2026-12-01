// Core mail logic shared by the API (send), the MTA (SMTP submission) and the worker (delivery).
//
// Sending (our user -> anyone):
//   compose MIME -> DKIM-sign -> raw to S3 (once) -> messages row (once) + sender's SENT entry
//   -> local recipients: internal delivery job          (no SMTP hop inside one provider)
//   -> remote recipients: deliveries rows (QUEUED)       (MTA worker: MX lookup + SMTP + retries)
//
// Receiving (anyone -> our users), the inbound pipeline:
//   raw from S3 -> parse -> messages row ONCE (dedupe by Message-ID) -> attachments by hash
//   -> per recipient: spam verdict -> thread -> mailbox entry (dedupe by (user, message))
//   -> quota -> contacts -> real-time notification -> async search indexing
import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { simpleParser } from 'mailparser';
import { bounceText, composeMime, newMessageId } from '../domain/compose.js';
import { normalizeAddress, normalizeSubject, referencedIds, routeRecipients, spamScore } from '../domain/mail.js';
import { signMessage } from '../domain/mailAuth.js';
import { issueToken } from './auth.js';
import { withTx } from './clients.js';
import { key } from './config.js';

export class MailError extends Error {
  constructor(status, code, message, extra = {}) {
    super(message);
    Object.assign(this, { status, code, extra });
  }
}

const snippetOf = (text) => (text ?? '').replace(/\s+/g, ' ').trim().slice(0, 140);

export class MailService {
  constructor({ pool, redis, blobs, config }) {
    Object.assign(this, { pool, redis, blobs, config });
    this._dkimKey = null;
  }

  get dkimKey() {
    this._dkimKey ??= readFileSync(this.config.dkim.privateKeyPath, 'utf8');
    return this._dkimKey;
  }

  // ================================================================== users

  async createUser({ username, name, quota_bytes: quota }) {
    if (!/^[a-z0-9._-]{1,32}$/.test(username ?? '')) throw new MailError(400, 'BAD_USERNAME', 'username: 1-32 chars of a-z 0-9 . _ -');
    const address = `${username}@${this.config.domain}`;
    try {
      const { rows } = await this.pool.query(
        'INSERT INTO users (address, name, quota_bytes) VALUES ($1, $2, $3) RETURNING user_id',
        [address, name ?? username, quota ?? this.config.limits.defaultQuotaBytes]);
      return { user_id: rows[0].user_id, address, name: name ?? username, token: issueToken(rows[0].user_id, this.config.authSecret) };
    } catch (err) {
      if (err.code === '23505') throw new MailError(409, 'TAKEN', 'address already exists');
      throw err;
    }
  }

  async userByAddress(address) {
    return (await this.pool.query('SELECT * FROM users WHERE address = $1', [address])).rows[0] ?? null;
  }

  async userById(id) {
    return (await this.pool.query('SELECT * FROM users WHERE user_id = $1', [id])).rows[0] ?? null;
  }

  // ================================================================== attachments (upload first, CAS)

  async putBlob(c, buf, contentType) {
    const stored = await this.blobs.putContent('blobs', buf, contentType);
    await c.query(
      `INSERT INTO blobs (sha256, s3_key, size_bytes, ref_count) VALUES ($1, $2, $3, 1)
       ON CONFLICT (sha256) DO UPDATE SET ref_count = blobs.ref_count + 1`, [stored.sha, stored.key, stored.size]);
    return stored;
  }

  async upload(userId, { filename, contentType, content }) {
    if (!content?.length) throw new MailError(400, 'EMPTY', 'empty upload');
    if (content.length > this.config.limits.maxMessageBytes) throw new MailError(413, 'TOO_LARGE', 'attachment too large');
    return withTx(this.pool, async (c) => {
      const stored = await this.putBlob(c, content, contentType);
      const uploadId = `up_${randomBytes(8).toString('hex')}`;
      await c.query('INSERT INTO uploads (upload_id, user_id, filename, content_type, sha256, size_bytes) VALUES ($1, $2, $3, $4, $5, $6)',
        [uploadId, userId, filename, contentType, stored.sha, stored.size]);
      return { upload_id: uploadId, filename, size: stored.size, sha256: stored.sha, deduplicated: stored.deduplicated };
    });
  }

  // ================================================================== sending

  async rateLimit(userId) {
    const k = key(`rate:send:${userId}:${Math.floor(Date.now() / 60_000)}`);
    const n = await this.redis.multi().incr(k).expire(k, 120).exec();
    if (n[0][1] > this.config.limits.sendsPerMinute) throw new MailError(429, 'RATE_LIMITED', 'sending too fast, try again in a minute');
  }

  /** HTTPS send from the web/mobile client. */
  async send(user, input) {
    await this.rateLimit(user.user_id);
    const list = (v) => [].concat(v ?? []).map((a) => {
      const n = normalizeAddress(a);
      if (!n) throw new MailError(400, 'BAD_ADDRESS', `invalid address: ${a}`);
      return n;
    });
    const to = list(input.to);
    const cc = list(input.cc);
    const bcc = list(input.bcc);
    const all = [...new Set([...to, ...cc, ...bcc])];
    if (!all.length) throw new MailError(400, 'NO_RECIPIENTS', 'at least one recipient required');
    if (all.length > this.config.limits.maxRecipients) throw new MailError(400, 'TOO_MANY_RECIPIENTS', 'too many recipients');

    let inReplyTo;
    let references = [];
    let subject = String(input.subject ?? '').slice(0, 998);
    let threadId = null;
    if (input.reply_to_message_pk) {
      const orig = (await this.pool.query(
        `SELECT m.message_id, m.references_ids, m.subject, mb.thread_id FROM mailbox mb JOIN messages m USING (message_pk)
          WHERE mb.user_id = $1 AND mb.message_pk = $2`, [user.user_id, input.reply_to_message_pk])).rows[0];
      if (!orig) throw new MailError(404, 'NOT_FOUND', 'message to reply to not found');
      inReplyTo = orig.message_id;
      references = [...orig.references_ids, orig.message_id];
      if (!subject) subject = /^re:/i.test(orig.subject) ? orig.subject : `Re: ${orig.subject}`;
      threadId = orig.thread_id;
    }

    const uploads = [];
    for (const id of [].concat(input.attachments ?? [])) {
      const u = (await this.pool.query('SELECT u.*, b.s3_key FROM uploads u JOIN blobs b USING (sha256) WHERE upload_id = $1 AND user_id = $2', [id, user.user_id])).rows[0];
      if (!u) throw new MailError(400, 'BAD_ATTACHMENT', `unknown upload ${id}`);
      uploads.push({ ...u, content: await this.blobs.get(u.s3_key) });
    }

    const messageId = newMessageId(this.config.domain);
    const raw = await composeMime({
      from: { name: user.name, address: user.address }, to, cc, subject, text: input.text ?? '', html: input.html,
      messageId, inReplyTo, references,
      attachments: uploads.map((u) => ({ filename: u.filename, contentType: u.content_type, content: u.content })),
    });
    const signed = await signMessage(raw, { domain: this.config.domain, selector: this.config.dkim.selector, privateKey: this.dkimKey });

    return this.storeOutgoing(user, signed, {
      messageId, to, cc, subject, text: input.text ?? '', html: input.html ?? null, inReplyTo, references, threadId,
      attachments: uploads.map((u) => ({ filename: u.filename, content_type: u.content_type, size_bytes: Number(u.size_bytes), sha256: u.sha256 })),
    }, all);
  }

  /** SMTP submission (port 587) from a desktop client: raw MIME already composed by the client. */
  async submitRaw(user, raw, envelopeRecipients) {
    await this.rateLimit(user.user_id);
    const p = await simpleParser(raw);
    const fromAddr = normalizeAddress(p.from?.value?.[0]?.address ?? '');
    if (fromAddr !== user.address) throw new MailError(553, 'FROM_MISMATCH', `From must be ${user.address}`); // no spoofing via submission
    let message = raw;
    let messageId = p.messageId;
    if (!messageId) {
      messageId = newMessageId(this.config.domain);
      message = Buffer.concat([Buffer.from(`Message-ID: ${messageId}\r\n`), raw]);
    }
    const signed = await signMessage(message, { domain: this.config.domain, selector: this.config.dkim.selector, privateKey: this.dkimKey });
    const rcpts = envelopeRecipients.map(normalizeAddress).filter(Boolean);
    return this.storeOutgoing(user, signed, {
      messageId,
      to: (p.to?.value ?? []).map((a) => a.address?.toLowerCase()).filter(Boolean),
      cc: (p.cc?.value ?? []).map((a) => a.address?.toLowerCase()).filter(Boolean),
      subject: p.subject ?? '', text: p.text ?? '', html: p.html || null,
      inReplyTo: p.inReplyTo ?? null, references: [].concat(p.references ?? []),
      attachments: [], // kept inside the raw MIME; extracted for search/download when received
    }, rcpts);
  }

  async storeOutgoing(user, signed, meta, recipients) {
    if (Number(user.used_bytes) + signed.length > Number(user.quota_bytes)) {
      throw new MailError(403, 'QUOTA_EXCEEDED', 'your storage is full; delete mail to send');
    }
    const rawStored = await this.blobs.putContent('raw', signed, 'message/rfc822');
    const { local, remote } = routeRecipients(recipients, this.config.domain);

    const result = await withTx(this.pool, async (c) => {
      const msg = (await c.query(
        `INSERT INTO messages (message_id, from_address, from_name, to_addresses, cc_addresses, subject, snippet, body_text, body_html,
                               in_reply_to, references_ids, raw_key, size_bytes, has_attachments, auth_results)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15) RETURNING message_pk, sent_at`,
        [meta.messageId, user.address, user.name, meta.to, meta.cc, meta.subject, snippetOf(meta.text), meta.text, meta.html,
          meta.inReplyTo ?? null, meta.references ?? [], rawStored.key, signed.length, meta.attachments.length > 0,
          { internal: true, dkim: 'signed', selector: this.config.dkim.selector }])).rows[0];
      for (const a of meta.attachments) {
        await c.query('INSERT INTO attachments (message_pk, filename, content_type, size_bytes, sha256) VALUES ($1, $2, $3, $4, $5)',
          [msg.message_pk, a.filename, a.content_type, a.size_bytes, a.sha256]);
        await c.query('UPDATE blobs SET ref_count = ref_count + 1 WHERE sha256 = $1', [a.sha256]);
      }
      const threadId = meta.threadId ?? await this.findOrCreateThread(c, user.user_id, meta.subject, referencedIds(meta.inReplyTo, meta.references));
      await this.addToMailbox(c, user.user_id, msg.message_pk, threadId, ['SENT'], true, signed.length);
      const deliveries = [];
      for (const [domain, rcpts] of remote) {
        for (const r of rcpts) {
          const d = (await c.query(
            `INSERT INTO deliveries (message_pk, sender_user_id, envelope_from, recipient, domain, status)
             VALUES ($1, $2, $3, $4, $5, 'QUEUED') ON CONFLICT DO NOTHING RETURNING delivery_id`,
            [msg.message_pk, user.user_id, user.address, r, domain])).rows[0];
          if (d) deliveries.push({ delivery_id: d.delivery_id, recipient: r, status: 'QUEUED' });
        }
      }
      return { message_pk: msg.message_pk, sent_at: msg.sent_at, thread_id: threadId, deliveries };
    });

    if (local.length) {
      await this.enqueueInbound({ raw_key: rawStored.key, recipients: local, envelope_from: user.address, auth: { internal: true }, sender_user_id: user.user_id });
    }
    await this.enqueueIndex(result.message_pk);
    await this.notify(user.user_id, { type: 'SENT', message_pk: result.message_pk, subject: meta.subject });
    return {
      message_pk: result.message_pk, message_id: meta.messageId, thread_id: result.thread_id,
      local_recipients: local, remote_deliveries: result.deliveries, size_bytes: signed.length,
    };
  }

  // ================================================================== receiving

  enqueueInbound(job) {
    return this.redis.xadd(key('inbound'), '*', 'data', JSON.stringify({ ...job, received_at: Date.now() }));
  }

  enqueueIndex(messagePk) {
    return this.redis.xadd(key('index'), 'MAXLEN', '~', 100000, '*', 'message_pk', String(messagePk));
  }

  async findOrCreateThread(c, userId, subject, refIds) {
    if (refIds.length) {
      const t = (await c.query(
        `SELECT mb.thread_id FROM mailbox mb JOIN messages m USING (message_pk)
          WHERE mb.user_id = $1 AND m.message_id = ANY($2) ORDER BY mb.received_at DESC LIMIT 1`, [userId, refIds])).rows[0];
      if (t) return t.thread_id;
    }
    return (await c.query('INSERT INTO threads (user_id, subject) VALUES ($1, $2) RETURNING thread_id', [userId, subject || '(no subject)'])).rows[0].thread_id;
  }

  /** Returns true if a new mailbox entry was created (false = duplicate delivery). */
  async addToMailbox(c, userId, messagePk, threadId, labels, isRead, size) {
    const ins = await c.query(
      `INSERT INTO mailbox (user_id, message_pk, thread_id, labels, is_read) VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (user_id, message_pk) DO NOTHING RETURNING message_pk`, [userId, messagePk, threadId, labels, isRead]);
    if (!ins.rowCount) return false;
    await c.query('UPDATE threads SET message_count = message_count + 1, last_message_at = now() WHERE thread_id = $1', [threadId]);
    await c.query('UPDATE users SET used_bytes = used_bytes + $2 WHERE user_id = $1', [userId, size]);
    return true;
  }

  /**
   * Deliver one received message to our local recipients. Idempotent: safe to retry
   * (message deduped by Message-ID, mailbox entries by (user, message)).
   * @returns {{delivered: string[], duplicates: string[], failed: Array<{recipient, reason}>}}
   */
  async deliverInbound(job) {
    const raw = await this.blobs.get(job.raw_key);
    const p = await simpleParser(raw);
    const messageId = p.messageId ?? `<generated-${randomBytes(8).toString('hex')}@${this.config.domain}>`;
    const from = p.from?.value?.[0] ?? {};
    const fromAddress = normalizeAddress(from.address ?? '') ?? job.envelope_from ?? '';
    const auth = job.auth ?? {};

    // Attachments to content-addressed storage (outside the transaction: S3 writes are idempotent).
    const atts = [];
    for (const a of p.attachments ?? []) {
      const stored = await this.blobs.putContent('blobs', a.content, a.contentType);
      atts.push({ filename: a.filename ?? 'attachment', content_type: a.contentType, size_bytes: a.size ?? a.content.length, stored });
    }

    const outcome = { delivered: [], duplicates: [], failed: [], spam: [] };
    const notifications = [];
    let newMessagePk = null;

    await withTx(this.pool, async (c) => {
      const up = (await c.query(
        `INSERT INTO messages (message_id, from_address, from_name, to_addresses, cc_addresses, subject, snippet, body_text, body_html,
                               in_reply_to, references_ids, raw_key, size_bytes, has_attachments, auth_results, sent_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, COALESCE($16, now()))
         ON CONFLICT (message_id) DO UPDATE SET message_id = EXCLUDED.message_id
         RETURNING message_pk, size_bytes, (xmax = 0) AS inserted`,
        [messageId, fromAddress, from.name || null,
          (p.to?.value ?? []).map((a) => a.address?.toLowerCase()).filter(Boolean),
          (p.cc?.value ?? []).map((a) => a.address?.toLowerCase()).filter(Boolean),
          p.subject ?? '', snippetOf(p.text), p.text ?? '', p.html || null, p.inReplyTo ?? null, [].concat(p.references ?? []),
          job.raw_key, raw.length, atts.length > 0, auth, p.date ?? null])).rows[0];
      const messagePk = up.message_pk;
      if (up.inserted) {
        newMessagePk = messagePk;
        for (const a of atts) {
          await c.query(
            `INSERT INTO blobs (sha256, s3_key, size_bytes, ref_count) VALUES ($1, $2, $3, 1)
             ON CONFLICT (sha256) DO UPDATE SET ref_count = blobs.ref_count + 1`, [a.stored.sha, a.stored.key, a.stored.size]);
          await c.query('INSERT INTO attachments (message_pk, filename, content_type, size_bytes, sha256) VALUES ($1, $2, $3, $4, $5)',
            [messagePk, a.filename, a.content_type, a.size_bytes, a.stored.sha]);
        }
      }

      const refs = referencedIds(p.inReplyTo, p.references);
      for (const rcpt of job.recipients) {
        const u = (await c.query('SELECT * FROM users WHERE address = $1', [rcpt])).rows[0];
        if (!u) {
          outcome.failed.push({ recipient: rcpt, reason: '550 5.1.1 no such user' });
          continue;
        }
        if (Number(u.used_bytes) + raw.length > Number(u.quota_bytes)) {
          outcome.failed.push({ recipient: rcpt, reason: '552 5.2.2 mailbox full' });
          continue;
        }
        const fb = (await c.query('SELECT verdict FROM sender_feedback WHERE user_id = $1 AND sender = $2', [u.user_id, fromAddress])).rows[0];
        const verdict = spamScore({
          auth, subject: p.subject, text: p.text, sender: fromAddress,
          userBlocked: fb?.verdict === 'BLOCK', userAllowed: fb?.verdict === 'ALLOW', threshold: this.config.spamThreshold,
        });
        const isSpam = verdict.spam || auth.action === 'quarantine';
        if (up.inserted) {
          await c.query('UPDATE messages SET spam_score = $2, spam_reasons = $3 WHERE message_pk = $1', [messagePk, verdict.score, verdict.reasons]);
        }
        const threadId = await this.findOrCreateThread(c, u.user_id, p.subject ?? '', refs);
        const added = await this.addToMailbox(c, u.user_id, messagePk, threadId, [isSpam ? 'SPAM' : 'INBOX'], false, raw.length);
        if (!added) {
          outcome.duplicates.push(rcpt);
          continue;
        }
        outcome.delivered.push(rcpt);
        if (isSpam) outcome.spam.push(rcpt);
        notifications.push({ userId: u.user_id, event: { type: 'NEW_MAIL', message_pk: messagePk, thread_id: threadId, from: fromAddress, subject: p.subject ?? '', spam: isSpam } });
      }
    });

    for (const n of notifications) {
      await this.notify(n.userId, n.event);
      if (!n.event.spam) await this.addContact(n.userId, fromAddress, p.from?.value?.[0]?.name);
    }
    if (newMessagePk) await this.enqueueIndex(newMessagePk);

    // Internal sends: unknown user / full mailbox -> bounce to our sender (never bounce a bounce).
    if (job.sender_user_id && job.envelope_from) {
      for (const f of outcome.failed) await this.bounce(job.sender_user_id, f.recipient, f.reason, p.subject ?? '', 1);
    }
    return outcome;
  }

  /** Non-delivery report from MAILER-DAEMON to one of our users (envelope sender <> : no loops). */
  async bounce(senderUserId, recipient, reason, originalSubject, attempts) {
    const sender = await this.userById(senderUserId);
    if (!sender) return;
    const raw = await composeMime({
      from: { name: 'Mail Delivery Subsystem', address: `mailer-daemon@${this.config.domain}` },
      to: [sender.address],
      subject: `Undelivered Mail Returned to Sender: ${originalSubject}`,
      text: bounceText({ recipient, reason, attempts, originalSubject }),
      messageId: newMessageId(this.config.domain),
    });
    const stored = await this.blobs.putContent('raw', raw, 'message/rfc822');
    await this.enqueueInbound({ raw_key: stored.key, recipients: [sender.address], envelope_from: '', auth: { internal: true } });
  }

  // ================================================================== side channels

  async notify(userId, event) {
    await this.redis.publish(key(`user:${userId}`), JSON.stringify({ ...event, at: Date.now() }));
    // Mobile: a push (FCM/APNs) carries only a "sync" hint, never the whole mail.
  }

  /** Contact autocomplete: a Redis sorted set used as a prefix trie (ZRANGEBYLEX). */
  async addContact(userId, address, name) {
    if (!address || address.startsWith('mailer-daemon@')) return;
    const display = name ? `${name} <${address}>` : address;
    const tokens = new Set([address, ...(name ?? '').toLowerCase().split(/\s+/).filter(Boolean)]);
    const k = key(`contacts:${userId}`);
    const pipe = this.redis.pipeline();
    for (const t of tokens) pipe.zadd(k, 0, `${t.toLowerCase()}\x01${display}`);
    await pipe.exec();
  }

  async searchContacts(userId, prefix) {
    const q = String(prefix ?? '').toLowerCase();
    if (!q) return [];
    const hits = await this.redis.zrangebylex(key(`contacts:${userId}`), `[${q}`, `[${q}\xff`, 'LIMIT', 0, 50);
    return [...new Set(hits.map((h) => h.split('\x01')[1]))].slice(0, 10);
  }
}
