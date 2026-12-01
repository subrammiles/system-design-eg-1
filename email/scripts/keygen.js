// Generates the "internet" the providers live in (idempotent; keeps existing keys):
//   - a DKIM keypair per domain (private key for signing, public key published in DNS)
//   - DNS zone files: MX, A, SPF (TXT), DKIM (selector._domainkey TXT), DMARC (_dmarc TXT)
//   - a CoreDNS config serving those zones
//   - a self-signed TLS certificate for SMTP STARTTLS
//
// Env: CONF_DIR (/conf), DOMAINS as "domain:mxIp:outboundIp:dmarcPolicy,..."
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createPublicKey, generateKeyPairSync } from 'node:crypto';
import selfsigned from 'selfsigned';

const dir = process.env.CONF_DIR ?? '/conf';
const domains = (process.env.DOMAINS ?? 'alpha.test:172.30.0.10:172.30.0.11:reject,beta.test:172.30.0.20:172.30.0.21:quarantine')
  .split(',').map((d) => {
    const [domain, mxIp, outIp, policy] = d.split(':');
    return { domain, mxIp, outIp, policy };
  });
const dnsIp = process.env.DNS_IP ?? '172.30.0.2';
const flakyIp = process.env.FLAKY_MX_IP ?? '172.30.0.99'; // nothing listens there -> connection refused/timeouts

for (const sub of ['keys', 'zones', 'tls']) mkdirSync(`${dir}/${sub}`, { recursive: true });
const serial = '2026112901';
const soa = (origin) => `$ORIGIN ${origin}.\n$TTL 60\n@ IN SOA ns.${origin}. hostmaster.${origin}. ${serial} 3600 600 86400 60\n@ IN NS ns.${origin}.\nns IN A ${dnsIp}\n`;
const txt = (s) => s.match(/.{1,200}/g).map((p) => `"${p}"`).join(' '); // TXT strings are max 255 chars

const corefile = [];
for (const d of domains) {
  const keyPath = `${dir}/keys/${d.domain}.private.pem`;
  if (!existsSync(keyPath)) {
    const { privateKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
    writeFileSync(keyPath, privateKey.export({ type: 'pkcs8', format: 'pem' }), { mode: 0o644 });
  }
  const pub = createPublicKey(readFileSync(keyPath)).export({ type: 'spki', format: 'der' }).toString('base64');
  writeFileSync(`${dir}/zones/${d.domain}.db`, `${soa(d.domain)}
@ IN MX 10 mx.${d.domain}.
mx IN A ${d.mxIp}
@ IN TXT "v=spf1 ip4:${d.outIp} ip4:${d.mxIp} -all"
default._domainkey IN TXT ${txt(`v=DKIM1; k=rsa; p=${pub}`)}
_dmarc IN TXT "v=DMARC1; p=${d.policy}; adkim=r; aspf=r"
`);
  corefile.push(`${d.domain}:53 {\n  file /conf/zones/${d.domain}.db\n  log\n}`);
}

// flaky.test: MX exists but its server is down -> temporary failures -> retries -> eventual bounce.
writeFileSync(`${dir}/zones/flaky.test.db`, `${soa('flaky.test')}\n@ IN MX 10 mx.flaky.test.\nmx IN A ${flakyIp}\n`);
corefile.push('flaky.test:53 {\n  file /conf/zones/flaky.test.db\n}');
// Everything else under .test does not exist (NXDOMAIN) -> permanent failure -> immediate bounce.
writeFileSync(`${dir}/zones/test.db`, soa('test'));
corefile.push('test:53 {\n  file /conf/zones/test.db\n}');
writeFileSync(`${dir}/Corefile`, `${corefile.join('\n')}\n`);

if (!existsSync(`${dir}/tls/key.pem`)) {
  const pems = selfsigned.generate([{ name: 'commonName', value: 'mail.test' }], {
    days: 825, keySize: 2048, extensions: [{ name: 'subjectAltName', altNames: domains.map((d) => ({ type: 2, value: `mx.${d.domain}` })) }],
  });
  writeFileSync(`${dir}/tls/key.pem`, pems.private, { mode: 0o644 });
  writeFileSync(`${dir}/tls/cert.pem`, pems.cert);
}
console.log(`keygen: zones for ${domains.map((d) => d.domain).join(', ')}, flaky.test, test (NXDOMAIN); DKIM + TLS ready in ${dir}`);
