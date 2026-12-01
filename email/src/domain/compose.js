// Build an RFC 5322 / MIME message. Attachments are base64-encoded MIME parts (SMTP is a text
// protocol). Bcc recipients go in the SMTP envelope only, never in the headers.
import MailComposer from 'nodemailer/lib/mail-composer/index.js';
import { randomUUID } from 'node:crypto';

export function newMessageId(domain) {
  return `<${randomUUID()}@${domain}>`;
}

/**
 * @param {object} m
 * @param {{name?: string, address: string}} m.from
 * @param {string[]} m.to
 * @param {string[]} [m.cc]
 * @param {string} m.subject
 * @param {string} [m.text]
 * @param {string} [m.html]
 * @param {string} m.messageId
 * @param {string} [m.inReplyTo]
 * @param {string[]} [m.references]
 * @param {Array<{filename: string, contentType: string, content: Buffer}>} [m.attachments]
 * @returns {Promise<Buffer>}
 */
export function composeMime(m) {
  const mail = new MailComposer({
    from: m.from,
    to: m.to,
    cc: m.cc?.length ? m.cc : undefined,
    subject: m.subject,
    text: m.text,
    html: m.html,
    messageId: m.messageId,
    inReplyTo: m.inReplyTo,
    references: m.references?.length ? m.references : undefined,
    date: m.date ?? new Date(),
    attachments: (m.attachments ?? []).map((a) => ({ filename: a.filename, contentType: a.contentType, content: a.content })),
    headers: { 'X-Mailer': 'system-design-mail/1.0' },
  });
  return new Promise((resolve, reject) => mail.compile().build((err, buf) => (err ? reject(err) : resolve(buf))));
}

/** Delivery Status Notification text for a bounce. */
export function bounceText({ recipient, reason, attempts, originalSubject }) {
  return [
    'This is the mail system at host ' + recipient.split('@')[1] + ' delivery service.',
    '',
    `Your message "${originalSubject}" could not be delivered to:`,
    '',
    `    ${recipient}`,
    '',
    `Reason: ${reason}`,
    `Attempts: ${attempts}`,
  ].join('\n');
}
