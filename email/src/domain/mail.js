// Pure email logic: addresses, threading, search syntax, spam scoring, SMTP result handling.

// ------------------------------------------------------------------ addresses

const ADDR_RE = /^[a-z0-9._%+-]{1,64}@[a-z0-9.-]{1,253}\.[a-z]{2,}$/i;

export function normalizeAddress(a) {
  if (typeof a !== 'string') return null;
  const m = a.trim().match(/<([^>]+)>$/); // "Bob <bob@x.test>"
  const addr = (m ? m[1] : a).trim().toLowerCase();
  return ADDR_RE.test(addr) ? addr : null;
}

export const domainOf = (addr) => addr.slice(addr.lastIndexOf('@') + 1);
export const localPart = (addr) => addr.slice(0, addr.lastIndexOf('@'));

/** Split recipients into ours (deliver internally) and remote (group by domain -> one SMTP session each). */
export function routeRecipients(recipients, ourDomain) {
  const local = [];
  const remote = new Map();
  for (const r of recipients) {
    const d = domainOf(r);
    if (d === ourDomain) local.push(r);
    else {
      if (!remote.has(d)) remote.set(d, []);
      remote.get(d).push(r);
    }
  }
  return { local, remote };
}

// ------------------------------------------------------------------ threading

/** "Re: Fwd: RE: Hello" -> "hello" */
export function normalizeSubject(s = '') {
  return s.replace(/^\s*((re|fw|fwd|aw|wg)\s*(\[\d+\])?\s*:\s*)+/i, '').trim().toLowerCase();
}

/** Message-IDs this message refers to (In-Reply-To first, then References newest-first). */
export function referencedIds(inReplyTo, references) {
  const ids = [];
  const add = (v) => {
    for (const id of [].concat(v ?? []).join(' ').match(/<[^>]+>/g) ?? []) if (!ids.includes(id)) ids.push(id);
  };
  add(inReplyTo);
  add([].concat(references ?? []).join(' ').match(/<[^>]+>/g)?.reverse() ?? []);
  return ids;
}

// ------------------------------------------------------------------ search syntax

/**
 * Gmail-like query: free text plus operators
 *   from:bob  to:alice  subject:invoice  label:work  in:spam  is:unread  is:starred
 *   has:attachment  "exact phrase"  -excluded
 */
export function parseSearch(q = '') {
  const out = { text: [], from: null, to: null, subject: null, label: null, isUnread: null, isStarred: null, hasAttachment: null };
  const tokens = q.match(/(\w+:"[^"]*"|\w+:\S+|"[^"]*"|\S+)/g) ?? [];
  for (const t of tokens) {
    const m = t.match(/^(\w+):(.+)$/);
    const val = m ? m[2].replace(/^"|"$/g, '') : null;
    if (m && m[1] === 'from') out.from = val.toLowerCase();
    else if (m && m[1] === 'to') out.to = val.toLowerCase();
    else if (m && m[1] === 'subject') out.subject = val;
    else if (m && (m[1] === 'label' || m[1] === 'in')) out.label = val.toUpperCase();
    else if (m && m[1] === 'is' && val === 'unread') out.isUnread = true;
    else if (m && m[1] === 'is' && val === 'read') out.isUnread = false;
    else if (m && m[1] === 'is' && val === 'starred') out.isStarred = true;
    else if (m && m[1] === 'has' && val === 'attachment') out.hasAttachment = true;
    else out.text.push(t);
  }
  return { ...out, text: out.text.join(' ') };
}

// ------------------------------------------------------------------ spam

const SPAMMY = [/\blottery\b/i, /\bwire transfer\b/i, /\bviagra\b/i, /\bcrypto giveaway\b/i, /\burgent(ly)? (reply|action)\b/i, /\bclaim your prize\b/i];

/**
 * Multi-layer scoring: authentication results, content rules, then the user's own feedback.
 * @returns {{score: number, reasons: string[], spam: boolean}}
 */
export function spamScore({ auth, subject = '', text = '', sender = '', userBlocked = false, userAllowed = false, threshold = 5 }) {
  const reasons = [];
  let score = 0;
  if (auth && !auth.internal) {
    if (auth.dmarc === 'fail') { score += auth.dmarcPolicy === 'none' ? 2 : 5; reasons.push(`dmarc=fail (p=${auth.dmarcPolicy ?? 'none'})`); }
    if (auth.spf === 'fail') { score += 2; reasons.push('spf=fail'); } else if (auth.spf === 'softfail') { score += 1; reasons.push('spf=softfail'); }
    if (auth.dkim === 'fail') { score += 2; reasons.push('dkim=fail'); } else if (auth.dkim === 'none') { score += 1; reasons.push('dkim=none'); }
  }
  for (const re of SPAMMY) {
    if (re.test(subject) || re.test(text)) { score += 2; reasons.push(`content:${re.source.replace(/\\b/g, '')}`); }
  }
  if (/^[^a-z]*[A-Z]{12,}/.test(subject)) { score += 1; reasons.push('subject:shouting'); }
  if (userBlocked) { score += 10; reasons.push(`user blocked ${sender}`); }
  if (userAllowed) { score = Math.min(score, threshold - 1); reasons.push(`user marked ${sender} not spam`); }
  return { score, reasons, spam: score >= threshold };
}

// ------------------------------------------------------------------ SMTP delivery results

/**
 * Store-and-forward rules: 5xx = permanent (bounce now), 4xx / network trouble = temporary
 * (retry with backoff), give up after maxAttempts.
 */
export function classifySmtpError(err) {
  const code = err?.responseCode;
  if (code >= 500 && code < 600) return 'permanent';
  if (code >= 400 && code < 500) return 'temporary';
  if (['ENOTFOUND', 'ENODATA', 'NXDOMAIN', 'EDNS_NO_MX'].includes(err?.code)) return 'permanent'; // domain has no mail server
  return 'temporary'; // ECONNREFUSED, ETIMEDOUT, ESOCKET, SERVFAIL...
}

export function nextAttemptDelay(attempt, baseMs) {
  return baseMs * 4 ** Math.max(0, attempt - 1); // 1m, 4m, 16m, 64m ... (demo uses a small base)
}
