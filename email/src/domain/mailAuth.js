// Email authentication: sign what we send (DKIM), verify what we receive (SPF + DKIM + DMARC).
//
//   SPF   - is the connecting IP allowed to send for the MAIL FROM domain? (TXT "v=spf1 ...")
//   DKIM  - does the signature over headers+body verify with the key at selector._domainkey.domain?
//   DMARC - does SPF or DKIM pass for a domain ALIGNED with the visible From:? If not, apply the
//           From domain's policy: p=reject (refuse at SMTP time), p=quarantine (spam), p=none.
import { authenticate } from 'mailauth';
import { dkimSign } from 'mailauth/lib/dkim/sign.js';

export async function signMessage(raw, { domain, selector, privateKey }) {
  const res = await dkimSign(raw, {
    canonicalization: 'relaxed/relaxed',
    algorithm: 'rsa-sha256',
    signatureData: [{ signingDomain: domain, selector, privateKey }],
  });
  if (res.errors?.length) throw new Error(`DKIM signing failed: ${res.errors.map((e) => e.message ?? e).join(', ')}`);
  return Buffer.concat([Buffer.from(res.signatures), Buffer.isBuffer(raw) ? raw : Buffer.from(raw)]);
}

/**
 * @returns {{spf, dkim, dmarc, dmarcPolicy, action: 'accept'|'quarantine'|'reject', headers: string}}
 */
export async function verifyMessage(raw, { ip, helo, sender, mta, resolver }) {
  const r = await authenticate(raw, { ip, helo, sender, mta, resolver, disableArc: true, disableBimi: true });
  const spf = r.spf?.status?.result ?? 'none';
  const dkimResults = r.dkim?.results ?? [];
  // mailauth reports an unsigned message as a single result with status 'none'.
  const dkim = dkimResults.some((d) => d.status?.result === 'pass') ? 'pass'
    : dkimResults.some((d) => !['none', undefined].includes(d.status?.result)) ? 'fail' : 'none';
  const dmarc = r.dmarc?.status?.result ?? 'none';
  const dmarcPolicy = r.dmarc?.policy ?? r.dmarc?.p ?? null;
  let action = 'accept';
  if (dmarc === 'fail' && dmarcPolicy === 'reject') action = 'reject';
  else if (dmarc === 'fail' && dmarcPolicy === 'quarantine') action = 'quarantine';
  return { spf, dkim, dmarc, dmarcPolicy, action, headers: r.headers ?? '' };
}
