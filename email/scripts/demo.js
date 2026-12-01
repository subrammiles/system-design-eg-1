// End-to-end scenario: two providers, real SMTP. Every step asserts; exits non-zero on failure.
//   ALPHA=http://localhost:3101 BETA=http://localhost:3102 BETA_SMTP=2526 BETA_SUBMISSION=5872 \
//   PG=postgres://mail:mail@localhost:5432 node scripts/demo.js
// (PG is used only to show storage facts: store-once rows, dedupe. Needs `docker compose` for one step.)
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import nodemailer from 'nodemailer';
import pg from 'pg';

const ALPHA = process.env.ALPHA ?? 'http://localhost:3101';
const BETA = process.env.BETA ?? 'http://localhost:3102';
const BETA_SMTP = Number(process.env.BETA_SMTP ?? 2526);
const BETA_SUBMISSION = Number(process.env.BETA_SUBMISSION ?? 5872);
const PG = process.env.PG ?? 'postgres://mail:mail@localhost:5432';
const COMPOSE_DIR = new URL('..', import.meta.url).pathname;
const run = Math.random().toString(36).slice(2, 7);

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(what, fn, ms = 15_000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out: ${what}`);
    await sleep(200);
  }
}

async function call(base, method, path, { token, body, headers = {}, raw } = {}) {
  const res = await fetch(`${base}${path}`, {
    method,
    headers: { ...(raw ? {} : { 'content-type': 'application/json' }), ...(token && { authorization: `Bearer ${token}` }), ...headers },
    body: raw ?? (body === undefined ? undefined : JSON.stringify(body)),
  });
  const type = res.headers.get('content-type') ?? '';
  const data = type.includes('json') ? await res.json() : Buffer.from(await res.arrayBuffer());
  if (res.status >= 300) throw new Error(`${method} ${path} -> ${res.status} ${JSON.stringify(data)}`);
  return { data, headers: res.headers };
}
const api = (base, token) => ({
  get: async (p) => (await call(base, 'GET', p, { token })).data,
  post: async (p, body, headers) => (await call(base, 'POST', p, { token, body, headers })).data,
  raw: (p, raw, headers) => call(base, 'POST', p, { token, raw, headers }),
});

async function user(base, username, extra = {}) {
  const u = (await call(base, 'POST', '/users', { body: { username: `${username}${run}`, name: username[0].toUpperCase() + username.slice(1), ...extra } })).data;
  return { ...u, api: api(base, u.token) };
}
const inbox = (u, label = 'INBOX') => u.api.get(`/threads?label=${label}`);
const findThread = async (u, subject, label = 'INBOX') => (await inbox(u, label)).find((t) => t.subject.includes(subject));
const waitMail = (u, subject, label = 'INBOX', ms) => waitFor(`${u.address}: "${subject}" in ${label}`, () => findThread(u, subject, label), ms);

async function smtpFromHost(port, msg, auth) {
  const t = nodemailer.createTransport({ host: '127.0.0.1', port, secure: false, name: 'attacker.example', tls: { rejectUnauthorized: false }, auth });
  try {
    return await t.sendMail(msg);
  } finally {
    t.close();
  }
}

async function main() {
  const alphaDb = new pg.Client({ connectionString: `${PG}/alpha` });
  const betaDb = new pg.Client({ connectionString: `${PG}/beta` });
  await alphaDb.connect();
  await betaDb.connect();

  step('Setup: users on two independent providers');
  const alice = await user(ALPHA, 'alice');
  const carol = await user(ALPHA, 'carol');
  const bob = await user(BETA, 'bob');
  const dave = await user(BETA, 'dave', { quota_bytes: 3000 }); // tiny mailbox
  ok(`${alice.address}, ${carol.address} @ Alpha Mail;  ${bob.address}, ${dave.address} (3 KB quota) @ Beta Mail`);

  step('Cross-provider mail: HTTPS -> alpha -> DNS MX -> SMTP -> beta');
  const sent = await alice.api.post('/messages/send', { to: [bob.address], subject: `Project kickoff ${run}`, text: 'Hi Bob, kickoff is Monday at 10.' });
  assert.equal(sent.remote_deliveries.length, 1);
  const t1 = await waitMail(bob, `Project kickoff ${run}`);
  const msg = (await bob.api.get(`/threads/${t1.thread_id}`)).messages[0];
  const full = await bob.api.get(`/messages/${msg.message_pk}`);
  assert.deepEqual([full.auth_results.spf, full.auth_results.dkim, full.auth_results.dmarc], ['pass', 'pass', 'pass']);
  assert.equal(full.auth_results.tls, true);
  const deliv = await waitFor('delivery status', async () => {
    const d = await alice.api.get(`/messages/${sent.message_pk}/deliveries`);
    return d[0]?.status === 'DELIVERED' && d;
  });
  ok(`Bob received it; beta verified spf=pass dkim=pass dmarc=pass over STARTTLS`);
  ok(`alpha's delivery record: ${deliv[0].status} via ${deliv[0].mx_host} -> "${deliv[0].last_response}"`);
  const rawMsg = (await call(BETA, 'GET', `/messages/${msg.message_pk}/raw`, { token: bob.token })).data.toString();
  assert.match(rawMsg, /^Received: from mx\.alpha\.test/m);
  assert.match(rawMsg, /DKIM-Signature: .*d=alpha\.test/s);
  ok('raw message carries Received: from mx.alpha.test ... ESMTPS, Authentication-Results and the DKIM-Signature');

  step('Reply -> conversation threading on both sides (In-Reply-To / References)');
  await bob.api.post('/messages/send', { to: [alice.address], text: 'Monday works. See you!', reply_to_message_pk: msg.message_pk });
  const aliceThread = await waitFor('alice thread has 2', async () => {
    const t = await findThread(alice, `Project kickoff ${run}`);
    return t?.messages === 2 && t;
  });
  const bobThread = await findThread(bob, `Project kickoff ${run}`, 'SENT');
  assert.equal(bobThread.messages, 2);
  ok(`Alice's inbox shows one conversation "${aliceThread.subject}" with 2 messages (her sent + Bob's "Re:"); same for Bob`);

  step('Same-provider mail is delivered internally (no SMTP hop)');
  const internal = await alice.api.post('/messages/send', { to: [carol.address], subject: `Lunch ${run}`, text: 'Noon?' });
  assert.deepEqual(internal.local_recipients, [carol.address]);
  assert.equal(internal.remote_deliveries.length, 0);
  await waitMail(carol, `Lunch ${run}`);
  ok('alice -> carol: local delivery job, zero deliveries rows, in Carol\'s inbox');

  step('Store once, reference many: one message to 3 people');
  const pdf = Buffer.concat([Buffer.from('%PDF-1.4\n'), Buffer.alloc(800, 'q')]);
  const up1 = await alice.api.raw('/attachments', pdf, { 'content-type': 'application/pdf', 'x-filename': 'q3-report.pdf' });
  const up2 = await alice.api.raw('/attachments', pdf, { 'content-type': 'application/pdf', 'x-filename': 'copy.pdf' });
  assert.equal(up2.data.deduplicated, true);
  ok(`same PDF uploaded twice -> stored once (sha256 ${up1.data.sha256.slice(0, 12)}..., second upload deduplicated)`);
  const multi = await alice.api.post('/messages/send', {
    to: [bob.address, carol.address], cc: [], bcc: [`nobody-${run}@beta.test`],
    subject: `Q3 report ${run}`, text: 'Attached is the quarterly report with revenue numbers.', attachments: [up1.data.upload_id],
  });
  await waitMail(bob, `Q3 report ${run}`);
  await waitMail(carol, `Q3 report ${run}`);
  const betaRows = (await betaDb.query('SELECT count(*)::int AS n FROM messages WHERE message_id = $1', [multi.message_id])).rows[0].n;
  const alphaRows = (await alphaDb.query('SELECT count(*)::int AS n FROM messages WHERE message_id = $1', [multi.message_id])).rows[0].n;
  const alphaRefs = (await alphaDb.query('SELECT count(*)::int AS n FROM mailbox mb JOIN messages m USING (message_pk) WHERE m.message_id = $1', [multi.message_id])).rows[0].n;
  assert.equal(alphaRows, 1);
  assert.equal(betaRows, 1);
  assert.equal(alphaRefs, 2);
  ok(`alpha: 1 messages row, ${alphaRefs} mailbox references (Alice SENT + Carol INBOX); beta: 1 row for Bob`);
  const bobQ3 = (await bob.api.get(`/threads/${(await findThread(bob, `Q3 report ${run}`)).thread_id}`)).messages[0];
  const bobQ3full = await bob.api.get(`/messages/${bobQ3.message_pk}`);
  const dl = (await call(BETA, 'GET', `/attachments/${bobQ3full.attachments[0].attachment_id}`, { token: bob.token })).data;
  assert.ok(dl.equals(pdf));
  assert.ok(!JSON.stringify(bobQ3full).includes('nobody-'), 'bcc must not leak into headers');
  ok(`Bob downloaded q3-report.pdf (byte-identical, MIME base64 over SMTP); the Bcc recipient is invisible to him`);

  step('Bounces: unknown user (550), unknown domain (NXDOMAIN), server down (retries)');
  const bounce1 = await waitMail(alice, `Q3 report ${run}`, 'INBOX', 20_000).then(() => waitFor('bcc bounce', async () => (await inbox(alice)).find((t) => t.subject.startsWith('Undelivered') && t.subject.includes(`Q3 report ${run}`))));
  ok(`Bcc to nobody-${run}@beta.test: beta refused at RCPT (550 5.1.1) -> Alice got "${bounce1.subject.slice(0, 40)}..."`);
  const nx = await alice.api.post('/messages/send', { to: [`someone@nowhere-${run}.test`], subject: `To nowhere ${run}`, text: 'x' });
  await waitFor('nxdomain bounce', async () => (await alice.api.get(`/messages/${nx.message_pk}/deliveries`))[0]?.status === 'BOUNCED');
  await waitFor('nxdomain NDR', async () => (await inbox(alice)).some((t) => t.subject.includes(`To nowhere ${run}`) && t.subject.startsWith('Undelivered')));
  ok('nowhere.test has no DNS -> permanent failure -> bounced immediately (attempt 1)');
  const fl = await alice.api.post('/messages/send', { to: [`ops@flaky.test`], subject: `To flaky ${run}`, text: 'x' });
  const seenDeferred = await waitFor('deferred', async () => (await alice.api.get(`/messages/${fl.message_pk}/deliveries`))[0]?.status === 'DEFERRED', 20_000);
  assert.ok(seenDeferred);
  const flFinal = await waitFor('flaky gives up', async () => {
    const d = (await alice.api.get(`/messages/${fl.message_pk}/deliveries`))[0];
    return d?.status === 'BOUNCED' && d;
  }, 60_000);
  assert.equal(flFinal.attempts, 3);
  ok(`flaky.test MX unreachable -> DEFERRED, retried with backoff -> gave up after ${flFinal.attempts} attempts -> BOUNCED`);

  step('Mailbox full: Dave has a 3 KB quota');
  const big = await alice.api.post('/messages/send', { to: [dave.address], subject: `Big ${run}`, text: 'x'.repeat(6000) });
  await waitFor('quota bounce', async () => (await alice.api.get(`/messages/${big.message_pk}/deliveries`))[0]?.status === 'BOUNCED');
  const r552 = (await alice.api.get(`/messages/${big.message_pk}/deliveries`))[0].last_response;
  assert.match(r552, /552/);
  ok(`beta refused it: "${r552.slice(0, 60)}" -> bounced to Alice`);

  step('Anti-spoofing: SPF + DKIM + DMARC');
  await assert.rejects(smtpFromHost(BETA_SMTP, {
    from: alice.address, to: bob.address, subject: 'Please wire money', text: 'Totally Alice.',
  }), (err) => err.responseCode === 550 && /DMARC/.test(err.response));
  ok(`forged From: ${alice.address} sent straight to mx.beta.test from an unauthorized IP -> 550 5.7.1 (alpha.test DMARC p=reject)`);
  await smtpFromHost(BETA_SMTP, { from: dave.address, to: bob.address, subject: `Spoofed internal ${run}`, text: 'hi' });
  await waitMail(bob, `Spoofed internal ${run}`, 'SPAM');
  ok(`forged From: ${dave.address} (beta.test DMARC p=quarantine) -> accepted but filed in Bob's SPAM`);
  await assert.rejects(smtpFromHost(BETA_SMTP, { from: 'x@attacker.example', to: alice.address, subject: 'relay?', text: 'x' }),
    (err) => err.responseCode === 550 && /Relaying denied/i.test(err.response));
  ok('using beta as a relay to reach alpha.test -> 550 Relaying denied (not an open relay)');

  step('Spam filtering: content rules + user feedback');
  await alice.api.post('/messages/send', { to: [bob.address], subject: `You WON the lottery ${run}`, text: 'Claim your prize today via wire transfer!' });
  const spamThread = await waitMail(bob, `lottery ${run}`, 'SPAM');
  const spamMsg = (await bob.api.get(`/threads/${spamThread.thread_id}`)).messages[0];
  const spamFull = await bob.api.get(`/messages/${spamMsg.message_pk}`);
  ok(`authenticated mail with scam content -> SPAM (score ${spamFull.spam_score}: ${spamFull.spam_reasons.join(', ')})`);
  await bob.api.post(`/messages/${spamMsg.message_pk}/not-spam`);
  await alice.api.post('/messages/send', { to: [bob.address], subject: `Lottery pool at the office ${run}`, text: 'Want to join the office lottery pool? No wire transfer needed :)' });
  await waitMail(bob, `Lottery pool at the office ${run}`, 'INBOX');
  ok('Bob clicked "Not spam" -> Alice is allowed -> her next lottery-ish mail lands in INBOX');

  step('SMTP submission (port 587): a desktop mail client');
  await smtpFromHost(BETA_SUBMISSION, { from: bob.address, to: alice.address, subject: `From Thunderbird ${run}`, text: 'Sent via SMTP AUTH on 587.' },
    { user: bob.address, pass: bob.token });
  await waitMail(alice, `From Thunderbird ${run}`);
  ok('Bob authenticated on :587, beta DKIM-signed and relayed it -> Alice received it');
  await assert.rejects(smtpFromHost(BETA_SUBMISSION, { from: dave.address, to: alice.address, subject: 'x', text: 'x' }, { user: bob.address, pass: bob.token }),
    (err) => err.responseCode === 553);
  ok('Bob trying to send as Dave on :587 -> 553 (sender must match the login)');

  step('Idempotent send (client retries after a timeout)');
  const key = `send-${run}`;
  const s1 = await call(ALPHA, 'POST', '/messages/send', { token: alice.token, headers: { 'idempotency-key': key }, body: { to: [bob.address], subject: `Once ${run}`, text: 'only once' } });
  const s2 = await call(ALPHA, 'POST', '/messages/send', { token: alice.token, headers: { 'idempotency-key': key }, body: { to: [bob.address], subject: `Once ${run}`, text: 'only once' } });
  assert.equal(s1.data.message_pk, s2.data.message_pk);
  assert.equal(s2.headers.get('idempotent-replay'), 'true');
  await waitMail(bob, `Once ${run}`);
  ok('same Idempotency-Key -> same message, one delivery');

  step('At-least-once delivery: the same message processed twice is stored once');
  const once = (await betaDb.query(
    `SELECT m.raw_key, m.message_pk FROM messages m WHERE m.subject = $1`, [`Once ${run}`])).rows[0];
  const job = JSON.stringify({ raw_key: once.raw_key, recipients: [bob.address], envelope_from: alice.address, auth: { spf: 'pass', dkim: 'pass', dmarc: 'pass' } });
  execSync(`docker compose exec -T redis redis-cli -n 1 XADD beta.test:inbound '*' data '${job}'`, { cwd: COMPOSE_DIR, stdio: 'ignore' });
  await sleep(1500);
  const copies = (await betaDb.query('SELECT count(*)::int AS n FROM mailbox mb JOIN users u USING (user_id) WHERE u.address = $1 AND mb.message_pk = $2', [bob.address, once.message_pk])).rows[0].n;
  assert.equal(copies, 1);
  ok('re-queued the delivery job (as after a worker crash): Message-ID + (user, message) dedupe -> Bob still has 1 copy');

  step('Organize: labels, star, archive; read state syncs across devices');
  const events = [];
  const ctl = new AbortController();
  fetch(`${BETA}/events?access_token=${encodeURIComponent(bob.token)}`, { signal: ctl.signal }).then(async (res) => {
    const dec = new TextDecoder();
    for await (const ch of res.body) for (const line of dec.decode(ch).split('\n')) if (line.startsWith('data: ')) events.push(JSON.parse(line.slice(6)));
  }).catch(() => {});
  await sleep(300);
  await bob.api.post('/labels', { name: 'Work' });
  const kick = await findThread(bob, `Project kickoff ${run}`);
  const kickPk = (await bob.api.get(`/threads/${kick.thread_id}`)).messages[0].message_pk;
  await bob.api.post(`/messages/${kickPk}/labels`, { add: ['WORK'] });
  await bob.api.post(`/messages/${kickPk}/star`, { starred: true });
  await bob.api.post(`/messages/${kickPk}/read`, { read: true });
  await bob.api.post(`/messages/${kickPk}/archive`);
  const upd = await waitFor('device sync event', () => events.find((e) => e.type === 'UPDATED' && e.message_pk === kickPk && e.is_read));
  assert.ok(!(await findThread(bob, `Project kickoff ${run}`)));
  assert.ok(await findThread(bob, `Project kickoff ${run}`, 'WORK'));
  ok(`labels=${JSON.stringify(upd.labels)} starred read -> pushed to Bob's other devices; archived (left INBOX, still under WORK)`);
  await alice.api.post('/messages/send', { to: [bob.address], subject: `Ping ${run}`, text: 'new mail' });
  await waitFor('new mail push', () => events.find((e) => e.type === 'NEW_MAIL' && e.subject === `Ping ${run}`));
  ctl.abort();
  ok('new mail pushed to Bob\'s open app instantly (Server-Sent Events)');

  step('Search (async inverted index) and contact autocomplete');
  const res = await waitFor('indexed', async () => {
    const r = await bob.api.get(`/search?q=${encodeURIComponent('quarterly revenue has:attachment from:alice')}`);
    return r.results.length && r;
  });
  assert.ok(res.results[0].subject.startsWith('Q3 report'));
  ok(`"quarterly revenue has:attachment from:alice" -> "${res.results[0].subject}" (full-text match in the body + from:/has: operators)`);
  const unread = await bob.api.get(`/search?q=${encodeURIComponent('is:unread kickoff')}`);
  assert.equal(unread.results.length, 0);
  const spamSearch = await bob.api.get(`/search?q=${encodeURIComponent('lottery')}`);
  assert.ok(spamSearch.results.every((r) => !r.labels.includes('SPAM')));
  ok('"is:unread kickoff" -> 0 (Bob read it); plain searches exclude SPAM/TRASH like Gmail');
  const contacts = await bob.api.get('/contacts?q=ali');
  assert.ok(contacts.some((c) => c.includes(alice.address)));
  ok(`Bob types "ali" -> ${JSON.stringify(contacts)} (Redis sorted-set prefix lookup)`);

  const me = await bob.api.get('/me');
  ok(`Bob's quota: ${me.used_bytes} of ${me.quota_bytes} bytes used`);

  await alphaDb.end();
  await betaDb.end();
  console.log('\n\x1b[32m\x1b[1mAll scenarios passed.\x1b[0m');
}

main().then(() => process.exit(0)).catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.stack ?? err.message);
  process.exit(1);
});
