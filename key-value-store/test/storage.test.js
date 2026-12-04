import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Storage } from '../src/node/storage.js';

test('the append-only log survives a restart, and is compacted on open', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'kv-'));
  const s = new Storage(dir, 'n1');
  await s.open();
  for (let i = 1; i <= 5; i++) await s.put('k', [{ value: `v${i}`, vc: { n1: s.nextCounter() } }]);
  await s.put('other', [{ value: 'x', vc: { n1: s.nextCounter() } }]);
  await s.addHint('n2', 'h', [{ value: 'for-n2', vc: { n1: s.nextCounter() } }]);
  assert.equal((await readFile(join(dir, 'n1.log'), 'utf8')).trim().split('\n').length, 6, '6 appends');

  const reopened = new Storage(dir, 'n1');
  const r = await reopened.open();
  assert.deepEqual(r, { keys: 2, hints: 1 });
  assert.equal(reopened.get('k')[0].value, 'v5');
  assert.ok(reopened.nextCounter() > s.counter, 'the vector-clock counter continues, never reused');
  assert.equal((await readFile(join(dir, 'n1.log'), 'utf8')).trim().split('\n').length, 2, 'compacted to one line per key');
  assert.equal(reopened.readable('h')[0].value, 'for-n2', 'hints are readable while held');

  await reopened.removeHint('n2', 'h');
  assert.deepEqual(await new Storage(dir, 'n1').open(), { keys: 2, hints: 0 }, 'delivered hints stay delivered');
});
