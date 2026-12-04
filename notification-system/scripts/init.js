// Schema + templates (idempotent: safe to run on every start).
import { readFile } from 'node:fs/promises';
import { createPg, retry } from '../src/shared/clients.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));

const templates = [
  // name, category, channels, subject, body
  ['password_reset', 'security', ['email'], 'Reset your password', 'Hi {{name}}, use this link to reset your password: {{link}}'],
  ['otp', 'security', ['sms'], 'Your code', 'Your verification code is {{code}}. It expires in 5 minutes.'],
  ['order_shipped', 'transactional', ['email', 'push', 'inapp'], 'Order {{order}} shipped', 'Hi {{name}}, your order {{order}} is on its way.'],
  ['weekly_digest', 'marketing', ['email', 'inapp'], 'Your weekly digest', 'Hi {{name}}, here is what you missed this week.'],
  ['flash_sale', 'marketing', ['push', 'sms'], 'Flash sale', '{{discount}} off everything for the next 2 hours!'],
];
for (const [name, category, channels, subject, body] of templates) {
  await pool.query(
    `INSERT INTO templates (name, category, channels, subject, body) VALUES ($1, $2, $3, $4, $5)
     ON CONFLICT (name) DO UPDATE SET category = $2, channels = $3, subject = $4, body = $5`,
    [name, category, channels, subject, body],
  );
}
console.log(`schema ready, ${templates.length} templates`);
await pool.end();
