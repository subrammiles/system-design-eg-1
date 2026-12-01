// One codebase, one deployment per mail provider (e.g. alpha.test and beta.test).
const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

const domain = env('MAIL_DOMAIN', 'alpha.test');

export const config = {
  domain,                                            // addresses look like user@domain
  providerName: env('PROVIDER_NAME', domain),
  mtaHostname: env('MTA_HOSTNAME', `mx.${domain}`), // our SMTP name (EHLO / banner / Received)
  authSecret: env('AUTH_SECRET', 'dev-only-secret-change-me'),

  apiPort: num('API_PORT', 3000),
  smtpPort: num('SMTP_PORT', 25),          // server-to-server (MX)
  submissionPort: num('SUBMISSION_PORT', 587), // authenticated client submission

  databaseUrl: env('DATABASE_URL', `postgres://mail:mail@localhost:5432/${domain.split('.')[0]}`),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  redisPrefix: env('REDIS_PREFIX', `${domain}:`),
  s3: {
    endpoint: env('S3_ENDPOINT', 'http://localhost:9090'),
    bucket: env('S3_BUCKET', `${domain.replace(/\./g, '-')}-mail`),
  },
  dnsServer: env('DNS_SERVER', '127.0.0.1'),       // resolver for MX / SPF / DKIM / DMARC lookups
  dkim: {
    selector: env('DKIM_SELECTOR', 'default'),
    privateKeyPath: env('DKIM_PRIVATE_KEY', `/conf/keys/${domain}.private.pem`),
  },
  tls: {
    keyPath: env('TLS_KEY', '/conf/tls/key.pem'),
    certPath: env('TLS_CERT', '/conf/tls/cert.pem'),
  },

  limits: {
    maxMessageBytes: num('MAX_MESSAGE_BYTES', 25 * 1024 * 1024), // 25 MB like Gmail
    defaultQuotaBytes: num('DEFAULT_QUOTA_BYTES', 15 * 1024 ** 3), // 15 GB
    sendsPerMinute: num('SENDS_PER_MINUTE', 30),
    maxRecipients: num('MAX_RECIPIENTS', 100),
  },
  delivery: {
    maxAttempts: num('DELIVERY_MAX_ATTEMPTS', 6),
    retryBaseMs: num('DELIVERY_RETRY_BASE_MS', 60_000), // attempt n waits base * 4^(n-1)
    timeoutMs: num('SMTP_TIMEOUT_MS', 10_000),
  },
  spamThreshold: num('SPAM_THRESHOLD', 5),
};

export const key = (k) => `${config.redisPrefix}${k}`;
