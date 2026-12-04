// End-to-end walkthrough against the running stack (docker compose up -d --build).
// Every step asserts; exits non-zero on the first failure. Re-runnable: every run uses new users.
//   node scripts/demo.js           (~40 s)
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

const API = process.env.API_URL ?? 'http://localhost:3501';
const MOCK = process.env.PROVIDERS_URL ?? 'http://localhost:3502';
const RUN = randomUUID().slice(0, 6);

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function call(base, method, path, body, headers = {}) {
  const res = await fetch(`${base}${path}`, { method, headers: { 'content-type': 'application/json', ...headers }, body: body && JSON.stringify(body) });
  return { status: res.status, body: await res.json() };
}
const api = (method, path, body, headers) => call(API, method, path, body, headers);
const mode = (provider, m) => call(MOCK, 'POST', `/admin/providers/${provider}`, { mode: m });
const inboxOf = async (to) => (await call(MOCK, 'GET', `/messages?to=${encodeURIComponent(to)}`)).body;
const providerStats = async () => (await call(MOCK, 'GET', '/admin/providers')).body;

async function waitFor(what, fn, ms = 20000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(100);
  }
}

const users = {};
async function user(name, extra = {}) {
  const id = `${name}-${RUN}`;
  const u = { id, name: name[0].toUpperCase() + name.slice(1), email: `${id}@example.com`, phone: `+1555${Math.floor(Math.random() * 1e7)}`, pushToken: `tok-${id}`, tz: 'Asia/Kolkata', ...extra };
  assert.equal((await api('POST', '/users', u)).status, 201);
  users[name] = u;
  return u;
}
const notify = (u, template, data = {}, key = randomUUID()) => api('POST', '/notifications', { userId: u.id, template, data }, { 'Idempotency-Key': key });
const delivery = async (requestId, channel) => (await api('GET', `/notifications/${requestId}`)).body.deliveries.find((d) => d.channel === channel);
const settled = (requestId, channel, statuses = ['sent']) => waitFor(`${channel} delivery ${statuses.join('/')}`, async () => {
  const d = await delivery(requestId, channel);
  return statuses.includes(d.status) ? d : null;
});

/** Read Server-Sent Events from the inbox stream in the background. */
function listen(userId) {
  const events = [];
  const ctrl = new AbortController();
  (async () => {
    const res = await fetch(`${API}/users/${userId}/inbox/stream`, { signal: ctrl.signal });
    const decoder = new TextDecoder();
    let buf = '';
    for await (const chunk of res.body) {
      buf += decoder.decode(chunk, { stream: true });
      let i;
      while ((i = buf.indexOf('\n\n')) >= 0) {
        const block = buf.slice(0, i); buf = buf.slice(i + 2);
        const data = block.split('\n').find((l) => l.startsWith('data: '));
        if (data) events.push(JSON.parse(data.slice(6)));
      }
    }
  })().catch(() => {});
  return { events, close: () => ctrl.abort() };
}

async function main() {
  await waitFor('api', async () => (await fetch(`${API}/health`)).ok, 60000);
  await waitFor('providers', async () => (await fetch(`${MOCK}/health`)).ok, 60000);
  for (const p of ['email-a', 'email-b', 'sms-a', 'sms-b', 'push-a']) await mode(p, 'ok');

  step('One request fans out to every channel of the template');
  const alice = await user('alice');
  const sse = listen(alice.id);
  await sleep(300); // let the SSE subscription start
  const r1 = await notify(alice, 'order_shipped', { order: '#1001' });
  assert.equal(r1.status, 202);
  ok(`POST /notifications order_shipped -> 202 in ${r1.body.deliveries.map((d) => `${d.channel}:${d.status}`).join(', ')}`);
  for (const ch of ['email', 'push', 'inapp']) await settled(r1.body.requestId, ch);
  const mail = await inboxOf(alice.email);
  assert.equal(mail.length, 1);
  assert.equal(mail[0].subject, 'Order #1001 shipped');
  ok(`email delivered via ${mail[0].provider}: "${mail[0].subject}" / "${mail[0].body}"`);
  ok(`push delivered via push-a to ${alice.pushToken}`);
  await waitFor('SSE event', async () => sse.events.length > 0, 5000);
  sse.close();
  ok(`in-app: pushed live over Server-Sent Events -> ${JSON.stringify(sse.events[0].title)}`);
  const inbox = (await api('GET', `/users/${alice.id}/inbox`)).body;
  assert.equal(inbox.unread, 1);
  await api('POST', `/users/${alice.id}/inbox/${inbox.items[0].delivery_id}/read`);
  assert.equal((await api('GET', `/users/${alice.id}/inbox`)).body.unread, 0);
  ok('in-app inbox: 1 unread -> mark read -> 0 unread');

  step('Idempotency: a client retry never sends twice');
  const key = randomUUID();
  const a = await notify(alice, 'order_shipped', { order: '#1002' }, key);
  const b = await notify(alice, 'order_shipped', { order: '#1002' }, key);
  assert.equal(a.status, 202);
  assert.equal(b.status, 200);
  assert.equal(b.body.duplicate, true);
  assert.equal(b.body.requestId, a.body.requestId);
  await settled(a.body.requestId, 'email');
  assert.equal((await inboxOf(alice.email)).filter((m) => m.subject.includes('#1002')).length, 1);
  ok(`same Idempotency-Key twice -> 202 then 200 (duplicate, same requestId), 1 email sent`);
  const c = await notify(alice, 'order_shipped', { order: '#9999' }, key);
  assert.equal(c.status, 422);
  ok('same key with a different body -> 422 (a bug in the caller, not a retry)');

  step('Preferences: opt-outs per channel and category; security cannot be turned off');
  const bob = await user('bob');
  await api('PUT', `/users/${bob.id}/preferences`, { channel: 'push', category: 'marketing', enabled: false });
  const sale = await notify(bob, 'flash_sale', { discount: '30%' });
  const byCh = Object.fromEntries(sale.body.deliveries.map((d) => [d.channel, d]));
  assert.equal(byCh.push.status, 'skipped');
  assert.equal(byCh.push.reason, 'opted out');
  await settled(sale.body.requestId, 'sms');
  ok('bob opted out of marketing push: flash_sale -> push skipped ("opted out"), sms sent');
  const sec = await api('PUT', `/users/${bob.id}/preferences`, { channel: 'email', category: 'security', enabled: false });
  assert.equal(sec.status, 400);
  ok(`opting out of security email -> 400 "${sec.body.error}"`);

  step('Frequency cap: at most 2 marketing notifications per user per day');
  const carol = await user('carol');
  const sends = [];
  for (let i = 0; i < 3; i++) sends.push((await notify(carol, 'flash_sale', { discount: `${10 + i}%` })).body);
  assert.deepEqual(sends.map((s) => s.deliveries[0].status), ['queued', 'queued', 'skipped']);
  ok(`3 flash sales -> ${sends.map((s) => s.deliveries[0].status).join(', ')} ("${sends[2].deliveries[0].reason}")`);

  step("Quiet hours, in the user's own time zone: marketing waits, security doesn't");
  const dave = await user('dave', { tz: 'Asia/Kolkata' });
  const local = (offsetS) => {
    const d = new Date(Date.now() + offsetS * 1000);
    return new Intl.DateTimeFormat('en-GB', { timeZone: dave.tz, hourCycle: 'h23', hour: '2-digit', minute: '2-digit', second: '2-digit' }).format(d);
  };
  await api('PUT', `/users/${dave.id}/quiet-hours`, { start: local(-60), end: local(6) });
  const promo = await notify(dave, 'flash_sale', { discount: '50%' });
  const otp = await notify(dave, 'otp', { code: '481516' });
  const promoPush = promo.body.deliveries.find((d) => d.channel === 'push');
  assert.equal(promoPush.status, 'scheduled');
  ok(`quiet ${local(-60)}-${local(6)} Kolkata time: flash_sale push -> scheduled until ${new Date(promoPush.deliverAt).toISOString().slice(11, 19)} UTC`);
  const otpSms = await settled(otp.body.requestId, 'sms');
  ok(`otp sms -> sent immediately (${new Date(otpSms.sent_at) - new Date(otpSms.created_at)} ms): security ignores quiet hours`);
  const released = await settled(promo.body.requestId, 'push');
  assert.ok(new Date(released.sent_at) >= new Date(promoPush.deliverAt));
  ok(`quiet hours ended -> scheduler released it, sent at ${released.sent_at.slice(11, 19)} UTC`);

  step('Priority lanes: a password reset overtakes a 2,000-user campaign');
  const tag = `seg-${RUN}`;
  await api('POST', '/admin/users/bulk', { count: 2000, tag, optOutEvery: 10 });
  const camp = await api('POST', '/campaigns', { template: 'weekly_digest', tag });
  assert.equal(camp.status, 202);
  await waitFor('bulk backlog', async () => (await api('GET', '/admin/stats')).body.backlog.bulk > 300);
  const before = (await api('GET', '/admin/stats')).body.backlog.bulk;
  const t0 = Date.now();
  const reset = await notify(alice, 'password_reset', { link: 'https://example.com/r/abc' });
  const resetMail = await settled(reset.body.requestId, 'email');
  const tookMs = Date.now() - t0;
  const after = (await api('GET', '/admin/stats')).body.backlog.bulk ?? 0;
  assert.ok(after > 0, 'the campaign was still running');
  assert.ok(tookMs < 2000, `password reset took ${tookMs} ms`);
  ok(`password reset sent in ${tookMs} ms (via ${resetMail.provider}) with ${before} bulk deliveries queued ahead of it (${after} still left)`);
  const done = await waitFor('campaign drained', async () => {
    const s = (await api('GET', `/campaigns/${camp.body.campaignId}`)).body;
    const open = s.deliveries.filter((d) => ['queued', 'sending', 'retrying'].includes(d.status)).reduce((n, d) => n + d.n, 0);
    return s.status === 'fanned-out' && open === 0 ? s : null;
  }, 60000);
  const count = (ch, st) => done.deliveries.filter((d) => d.channel === ch && d.status === st).reduce((n, d) => n + d.n, 0);
  assert.equal(done.recipients, 2000);
  assert.equal(count('email', 'sent'), 1800);
  assert.equal(count('email', 'skipped'), 200);
  assert.equal(count('inapp', 'sent'), 2000);
  ok(`campaign: 2000 recipients -> email sent 1800, skipped 200 (opted out), in-app sent 2000`);

  step('Timeout = unknown outcome: retry the SAME provider, which deduplicates');
  const erin = await user('erin');
  await mode('email-a', 'slow-once');
  const pr = await notify(erin, 'password_reset', { link: 'https://example.com/r/xyz' });
  const d7 = await settled(pr.body.requestId, 'email');
  assert.equal(d7.attempts, 2);
  assert.equal(d7.provider, 'email-a');
  assert.match(d7.last_error, /timeout/);
  const erinMail = await inboxOf(erin.email);
  assert.equal(erinMail.length, 1);
  ok(`attempt 1: "${d7.last_error}" (email-a had actually sent it)`);
  ok('attempt 2: same provider, same Idempotency-Key -> "duplicate", not resent');
  ok(`erin received exactly ${erinMail.length} email. Failing over to email-b would have sent a second one.`);

  step('Provider outage: fail over to the backup, and the circuit breaker stops calling the dead one');
  await mode('email-a', 'fail');
  const rejectedBefore = (await providerStats())['email-a'].rejected;
  const results = [];
  for (let i = 0; i < 8; i++) {
    const f = await user(`frank${i}`);
    const r = await notify(f, 'order_shipped', { order: `#20${i}` });
    results.push(await settled(r.body.requestId, 'email'));
  }
  const calls = (await providerStats())['email-a'].rejected - rejectedBefore;
  const circuits = (await api('GET', '/admin/stats')).body.openCircuits;
  assert.ok(results.every((d) => d.provider === 'email-b' && d.attempts === 1));
  assert.ok(circuits.includes('email-a'), JSON.stringify(circuits));
  assert.ok(calls < 8, `email-a was called ${calls} times`);
  ok('email-a down: 8 of 8 emails delivered on the first attempt via email-b');
  ok(`email-a was called only ${calls} times, then its circuit opened (open circuits: ${circuits.join(', ')})`);
  await mode('email-a', 'ok');

  step('Retries with exponential backoff, then the dead-letter queue, then redrive');
  const grace = await user('grace');
  await mode('sms-a', 'fail'); await mode('sms-b', 'fail');
  const o = await notify(grace, 'otp', { code: '112358' });
  const dead = await settled(o.body.requestId, 'sms', ['failed']);
  assert.equal(dead.attempts, 4);
  const dlq = (await api('GET', '/admin/dlq')).body;
  assert.ok(dlq.some((x) => x.id === dead.id));
  ok(`both SMS providers down: ${dead.attempts} attempts (backoff ~200, 400, 800 ms) -> status "failed", in GET /admin/dlq`);
  ok(`last error: ${dead.last_error}`);
  await mode('sms-a', 'ok'); await mode('sms-b', 'ok');
  await waitFor('circuits closed', async () => !(await api('GET', '/admin/stats')).body.openCircuits.some((p) => p.startsWith('sms')), 10000);
  const rd = await api('POST', '/admin/dlq/redrive', { ids: [dead.id] });
  assert.equal(rd.body.redriven, 1);
  const fixed = await settled(o.body.requestId, 'sms');
  assert.equal((await inboxOf(grace.phone)).length, 1);
  ok(`providers back, circuits closed -> POST /admin/dlq/redrive -> sent via ${fixed.provider}`);

  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch(async (err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  for (const p of ['email-a', 'email-b', 'sms-a', 'sms-b', 'push-a']) await mode(p, 'ok').catch(() => {});
  process.exit(1);
});
