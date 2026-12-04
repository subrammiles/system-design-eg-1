import assert from 'node:assert/strict';
import { test } from 'node:test';
import { backoffMs, laneFor, localSeconds, planDeliveries, quietDelaySeconds, render } from '../src/shared/plan.js';

const user = { id: 'u1', name: 'Asha', email: 'asha@example.com', phone: '+911234', push_token: null, tz: 'UTC', quiet_start: null, quiet_end: null };
const tpl = (category, channels = ['email', 'sms', 'push', 'inapp']) => ({ name: 't', category, channels, subject: 'Hi {{name}}', body: 'Code {{code}}' });
const at = (hms) => new Date(`2026-03-10T${hms}Z`);

test('templates render from request data, then the user profile', () => {
  assert.equal(render('Hi {{name}}, code {{ code }}', { code: 42 }, user), 'Hi Asha, code 42');
  assert.equal(render('{{missing}}!', {}, user), '!');
});

test('lanes follow the category: security > transactional > marketing', () => {
  assert.deepEqual(['security', 'transactional', 'marketing'].map(laneFor), ['critical', 'normal', 'bulk']);
});

test('a channel without an address is skipped, not failed', () => {
  const plan = planDeliveries({ user, template: tpl('transactional'), now: at('12:00:00') });
  assert.deepEqual(plan.map((d) => [d.channel, d.status]), [['email', 'queued'], ['sms', 'queued'], ['push', 'skipped'], ['inapp', 'queued']]);
  assert.equal(plan.find((d) => d.channel === 'push').reason, 'no push address');
});

test('opt-out is per channel and category; security ignores it', () => {
  const prefs = new Map([['email:marketing', false], ['email:security', false]]);
  assert.equal(planDeliveries({ user, template: tpl('marketing', ['email']), prefs })[0].reason, 'opted out');
  assert.equal(planDeliveries({ user, template: tpl('transactional', ['email']), prefs })[0].status, 'queued');
  assert.equal(planDeliveries({ user, template: tpl('security', ['email']), prefs })[0].status, 'queued');
});

test('local time follows the user time zone', () => {
  assert.equal(localSeconds(at('00:00:00'), 'Asia/Kolkata'), 5.5 * 3600);       // UTC+5:30
  assert.equal(localSeconds(at('03:00:00'), 'America/New_York'), 23 * 3600);    // UTC-4 (DST) -> 23:00 the day before
});

test('quiet hours: same-day and overnight windows', () => {
  assert.equal(quietDelaySeconds(at('13:00:00'), 'UTC', '12:00', '14:00'), 3600);
  assert.equal(quietDelaySeconds(at('14:00:00'), 'UTC', '12:00', '14:00'), 0);   // end is exclusive
  assert.equal(quietDelaySeconds(at('23:00:00'), 'UTC', '22:00', '07:00'), 8 * 3600);
  assert.equal(quietDelaySeconds(at('06:30:00'), 'UTC', '22:00', '07:00'), 1800);
  assert.equal(quietDelaySeconds(at('12:00:00'), 'UTC', '22:00', '07:00'), 0);
  assert.equal(quietDelaySeconds(at('12:00:00'), 'UTC', null, null), 0);
  // 22:00-07:00 in Kolkata = 16:30-01:30 UTC
  assert.equal(quietDelaySeconds(at('17:00:00'), 'Asia/Kolkata', '22:00', '07:00'), 8.5 * 3600);
});

test('quiet hours delay marketing and transactional, never security', () => {
  const quiet = { ...user, quiet_start: '22:00', quiet_end: '07:00' };
  const now = at('23:00:00');
  const m = planDeliveries({ user: quiet, template: tpl('marketing', ['email']), now })[0];
  assert.equal(m.status, 'scheduled');
  assert.equal(m.deliverAt.toISOString(), '2026-03-11T07:00:00.000Z');
  assert.equal(planDeliveries({ user: quiet, template: tpl('security', ['sms']), now })[0].status, 'queued');
});

test('backoff grows exponentially, with jitter between half and full', () => {
  assert.deepEqual([1, 2, 3, 4].map((a) => backoffMs(a, 100, () => 1)), [100, 200, 400, 800]);
  assert.deepEqual([1, 2, 3, 4].map((a) => backoffMs(a, 100, () => 0)), [50, 100, 200, 400]);
});
