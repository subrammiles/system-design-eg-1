// Pure decision logic: given a user, a template and the user's preferences, what should happen
// on each channel? No I/O here, so every rule is unit-tested (test/plan.test.js).

export const LANES = ['critical', 'normal', 'bulk']; // strict priority order
export const CHANNELS = ['email', 'sms', 'push', 'inapp'];
export const laneFor = (category) => ({ security: 'critical', transactional: 'normal', marketing: 'bulk' })[category];

export function addressFor(user, channel) {
  return { email: user.email, sms: user.phone, push: user.push_token, inapp: user.id }[channel] ?? null;
}

/** {{name}} placeholders, from the request data first, then the user's profile. */
export function render(text, data, user) {
  return text.replace(/\{\{\s*(\w+)\s*\}\}/g, (_, k) => String(data?.[k] ?? user?.[k] ?? ''));
}

/** Seconds since local midnight in the user's time zone. */
export function localSeconds(now, tz) {
  const parts = new Intl.DateTimeFormat('en-GB', { timeZone: tz, hourCycle: 'h23', hour: '2-digit', minute: '2-digit', second: '2-digit' }).formatToParts(now);
  const get = (type) => Number(parts.find((p) => p.type === type).value);
  return (get('hour') % 24) * 3600 + get('minute') * 60 + get('second');
}

const toSeconds = (hms) => { const [h, m, s = 0] = String(hms).split(':').map(Number); return h * 3600 + m * 60 + s; };

/**
 * How many seconds until the user's quiet hours end (0 = not in quiet hours).
 * Windows may wrap midnight (22:00 -> 07:00).
 */
export function quietDelaySeconds(now, tz, start, end) {
  if (!start || !end) return 0;
  const s = localSeconds(now, tz);
  const a = toSeconds(start);
  const b = toSeconds(end);
  if (a === b) return 0;
  const inQuiet = a < b ? s >= a && s < b : s >= a || s < b;
  return inQuiet ? (b - s + 86400) % 86400 : 0;
}

/**
 * Decide each channel's fate. Security notifications (password reset, OTP) can't be opted out of
 * and ignore quiet hours: a user who requested a code at 3 a.m. wants it now.
 * (The marketing frequency cap needs a shared counter, so it is applied by the caller.)
 */
export function planDeliveries({ user, template, prefs = new Map(), data = {}, now = new Date() }) {
  const { category } = template;
  return template.channels.map((channel) => {
    const base = {
      channel, category, lane: laneFor(category), address: addressFor(user, channel),
      subject: render(template.subject, data, user), body: render(template.body, data, user),
      deliverAt: null, reason: null,
    };
    if (!base.address) return { ...base, status: 'skipped', reason: `no ${channel} address` };
    if (category !== 'security' && prefs.get(`${channel}:${category}`) === false) return { ...base, status: 'skipped', reason: 'opted out' };
    const delay = category === 'security' ? 0 : quietDelaySeconds(now, user.tz, user.quiet_start, user.quiet_end);
    if (delay > 0) return { ...base, status: 'scheduled', reason: 'quiet hours', deliverAt: new Date(now.getTime() + delay * 1000) };
    return { ...base, status: 'queued' };
  });
}

/** Exponential backoff with full jitter: random in [0.5, 1] x base x 2^(attempt-1). */
export function backoffMs(attempt, baseMs, random = Math.random) {
  const ceiling = baseMs * 2 ** (attempt - 1);
  return Math.round(ceiling / 2 + random() * (ceiling / 2));
}
