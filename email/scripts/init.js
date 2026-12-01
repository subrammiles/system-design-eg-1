// Per provider (idempotent): create its database, apply the schema, create its S3 bucket.
import { readFile } from 'node:fs/promises';
import pg from 'pg';
import { CreateBucketCommand, HeadBucketCommand } from '@aws-sdk/client-s3';
import { config } from '../src/shared/config.js';
import { createPg, createS3, retry } from '../src/shared/clients.js';

const url = new URL(config.databaseUrl);
const dbName = url.pathname.slice(1);
url.pathname = '/postgres';
// A pg.Client can't reconnect after a failed connect: use a fresh one per attempt.
const admin = await retry('postgres', async () => {
  const c = new pg.Client({ connectionString: url.toString() });
  try {
    await c.connect();
    return c;
  } catch (err) {
    await c.end().catch(() => {});
    throw err;
  }
});
const exists = await admin.query('SELECT 1 FROM pg_database WHERE datname = $1', [dbName]);
if (!exists.rowCount) {
  try {
    await admin.query(`CREATE DATABASE "${dbName}"`);
  } catch (err) {
    if (err.code !== '42P04') throw err; // created concurrently by the other provider's init
  }
}
await admin.end();

const pool = createPg();
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
await pool.end();

const s3 = createS3();
await retry('s3', async () => {
  try {
    await s3.send(new HeadBucketCommand({ Bucket: config.s3.bucket }));
  } catch (err) {
    if (err.$metadata?.httpStatusCode !== 404 && err.name !== 'NotFound') throw err;
    await s3.send(new CreateBucketCommand({ Bucket: config.s3.bucket }));
  }
});
console.log(`[${config.domain}] database ${dbName}, schema and bucket ${config.s3.bucket} ready`);
