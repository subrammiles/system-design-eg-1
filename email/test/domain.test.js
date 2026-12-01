import { test } from 'node:test';
import assert from 'node:assert/strict';
import { generateKeyPairSync } from 'node:crypto';
import { simpleParser } from 'mailparser';
import {
  classifySmtpError, nextAttemptDelay, normalizeAddress, normalizeSubject, parseSearch, referencedIds, routeRecipients, spamScore,
} from '../src/domain/mail.js';
import { composeMime, newMessageId } from '../src/domain/compose.js';
import { signMessage, verifyMessage } from '../src/domain/mailAuth.js';

test('addresses: normalize and route (local vs per-domain remote)', () => {
  assert.equal(normalizeAddress('Bob <Bob@Beta.TEST>'), 'bob@beta.test');
  assert.equal(normalizeAddress('not-an-address'), null);
  const r = routeRecipients(['a@alpha.test', 'b@beta.test', 'c@beta.test', 'd@gamma.test'], 'alpha.test');
  assert.deepEqual(r.local, ['a@alpha.test']);
  assert.deepEqual([...r.remote], [['beta.test', ['b@beta.test', 'c@beta.test']], ['gamma.test', ['d@gamma.test']]]);
});

test('threading helpers', () => {
  assert.equal(normalizeSubject('Re: Fwd: RE: Lunch plans'), 'lunch plans');
  assert.deepEqual(referencedIds('<b@x>', ['<a@x> <b@x>']), ['<b@x>', '<a@x>']);
});

test('search syntax', () => {
  const q = parseSearch('from:bob@beta.test has:attachment is:unread label:work "quarterly report" invoice');
  assert.equal(q.from, 'bob@beta.test');
  assert.equal(q.hasAttachment, true);
  assert.equal(q.isUnread, true);
  assert.equal(q.label, 'WORK');
  assert.equal(q.text, '"quarterly report" invoice');
});

test('spam scoring: auth, content, user feedback', () => {
  const clean = spamScore({ auth: { spf: 'pass', dkim: 'pass', dmarc: 'pass' }, subject: 'Lunch?', text: 'Noon?' });
  assert.equal(clean.spam, false);
  const spoof = spamScore({ auth: { spf: 'fail', dkim: 'none', dmarc: 'fail', dmarcPolicy: 'quarantine' }, subject: 'Hi' });
  assert.equal(spoof.spam, true);
  const scam = spamScore({ auth: { spf: 'pass', dkim: 'pass', dmarc: 'pass' }, subject: 'You won the LOTTERY', text: 'claim your prize via wire transfer' });
  assert.equal(scam.spam, true);
  assert.equal(spamScore({ auth: { internal: true }, subject: 'x', userBlocked: true, sender: 's' }).spam, true);
  assert.equal(spamScore({ auth: { spf: 'pass', dkim: 'pass', dmarc: 'pass' }, subject: 'lottery wire transfer', userAllowed: true }).spam, false);
});

test('SMTP results: 5xx permanent, 4xx/network temporary, exponential backoff', () => {
  assert.equal(classifySmtpError({ responseCode: 550 }), 'permanent');
  assert.equal(classifySmtpError({ responseCode: 452 }), 'temporary');
  assert.equal(classifySmtpError({ code: 'ECONNREFUSED' }), 'temporary');
  assert.equal(classifySmtpError({ code: 'ENOTFOUND' }), 'permanent');
  assert.deepEqual([1, 2, 3, 4].map((a) => nextAttemptDelay(a, 60_000) / 60_000), [1, 4, 16, 64]);
});

// ---- DKIM / SPF / DMARC with a fake DNS ----

const { publicKey, privateKey: keyObject } = generateKeyPairSync('rsa', { modulusLength: 2048 });
const privateKey = keyObject.export({ type: 'pkcs8', format: 'pem' }); // stored as PEM in production too
const pubB64 = publicKey.export({ type: 'spki', format: 'der' }).toString('base64');
const DNS = {
  'alpha.test': { TXT: [['v=spf1 ip4:10.0.0.11 -all']] },
  'default._domainkey.alpha.test': { TXT: [['v=DKIM1; k=rsa; p=', pubB64]] },
  '_dmarc.alpha.test': { TXT: [['v=DMARC1; p=reject']] },
};
const resolver = async (name, rr) => {
  const v = DNS[name.toLowerCase()]?.[rr];
  if (!v) throw Object.assign(new Error(`queryTxt ENOTFOUND ${name}`), { code: 'ENOTFOUND' });
  return v;
};

async function message(from = 'alice@alpha.test') {
  return composeMime({ from: { name: 'Alice', address: from }, to: ['bob@beta.test'], subject: 'Hello', text: 'Hi Bob', messageId: newMessageId('alpha.test') });
}

test('MIME compose with attachment, bcc not in headers', async () => {
  const raw = await composeMime({
    from: { address: 'alice@alpha.test' }, to: ['bob@beta.test'], subject: 'Report', text: 'see attached',
    messageId: '<m1@alpha.test>', attachments: [{ filename: 'r.pdf', contentType: 'application/pdf', content: Buffer.from('%PDF-1.4 hi') }],
  });
  const p = await simpleParser(raw);
  assert.equal(p.messageId, '<m1@alpha.test>');
  assert.equal(p.attachments[0].filename, 'r.pdf');
  assert.equal(p.attachments[0].content.toString(), '%PDF-1.4 hi');
  assert.match(raw.toString(), /Content-Transfer-Encoding: base64/);
});

test('signed mail from the authorized IP: SPF pass, DKIM pass, DMARC pass', async () => {
  const signed = await signMessage(await message(), { domain: 'alpha.test', selector: 'default', privateKey });
  const v = await verifyMessage(signed, { ip: '10.0.0.11', helo: 'mx.alpha.test', sender: 'alice@alpha.test', mta: 'mx.beta.test', resolver });
  assert.deepEqual([v.spf, v.dkim, v.dmarc, v.action], ['pass', 'pass', 'pass', 'accept']);
});

test('spoofed mail (wrong IP, no DKIM): DMARC fail -> p=reject', async () => {
  const v = await verifyMessage(await message(), { ip: '6.6.6.6', helo: 'evil.example', sender: 'alice@alpha.test', mta: 'mx.beta.test', resolver });
  assert.equal(v.spf, 'fail');
  assert.equal(v.dkim, 'none');
  assert.equal(v.dmarc, 'fail');
  assert.equal(v.action, 'reject');
});

test('tampered body breaks DKIM', async () => {
  const signed = (await signMessage(await message(), { domain: 'alpha.test', selector: 'default', privateKey })).toString();
  const tampered = signed.replace('Hi Bob', 'Send money to account 1234');
  const v = await verifyMessage(Buffer.from(tampered), { ip: '6.6.6.6', helo: 'x', sender: 'alice@alpha.test', mta: 'mx.beta.test', resolver });
  assert.equal(v.dkim, 'fail');
  assert.equal(v.action, 'reject');
});
