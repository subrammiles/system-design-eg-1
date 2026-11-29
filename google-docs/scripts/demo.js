// End-to-end scenario against the running stack (docker compose up). Every step asserts.
//   API1=http://localhost:8091 API2=http://localhost:8092 DATABASE_URL=postgres://docs:docs@localhost:5432/docs node scripts/demo.js
// Needs `docker compose` on PATH for the failover step (it kills the owner server).
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import WebSocket from 'ws';
import { createApi } from '../client/api.js';
import { DocClient } from '../client/docClient.js';
import { TextOperation } from '../src/ot/textOperation.js';

const API1 = process.env.API1 ?? 'http://localhost:8091';
const API2 = process.env.API2 ?? 'http://localhost:8092';
const DB = process.env.DATABASE_URL ?? 'postgres://docs:docs@localhost:5432/docs';
const COMPOSE_DIR = new URL('..', import.meta.url).pathname;
const api1 = createApi(API1);
const api2 = createApi(API2);
const clients = [];

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(what, fn, ms = 10_000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out: ${what}`);
    await sleep(50);
  }
}
const converged = (...cs) => cs.every((c) => c.connected && !c.pending && c.text === cs[0].text && c.revision === cs[0].revision);

async function client(user, docId, opts = {}) {
  const c = new DocClient({ apiUrls: [API1, API2], token: user.token, documentId: docId, name: user.name });
  c.on('client_error', (e) => console.error(`  [${user.name}] client error:`, e.message));
  clients.push(c);
  await c.open(opts);
  return c;
}

async function rawJoin(token, docId, endpoint) {
  const ws = new WebSocket(`${endpoint}?token=${encodeURIComponent(token)}`);
  const inbox = [];
  ws.on('message', (d) => inbox.push(JSON.parse(d)));
  await new Promise((r) => ws.once('open', r));
  ws.send(JSON.stringify({ type: 'JOIN_DOCUMENT', document_id: docId }));
  const joined = await waitFor('raw join', () => inbox.find((m) => m.type === 'JOINED' || m.type === 'ERROR'));
  return { ws, inbox, joined };
}

async function main() {
  step('Setup: users, a document, sharing (REST)');
  const [alice, bob, carol, dave] = await Promise.all(['Alice', 'Bob', 'Carol', 'Dave'].map((name) => api1.ok('POST', '/users', { body: { name } })));
  const doc = await api1.ok('POST', '/documents', { token: alice.token, body: { title: 'System Design Notes' } });
  const D = doc.document_id;
  await api1.ok('POST', `/documents/${D}/permissions`, { token: alice.token, body: { user_id: bob.user_id, role: 'EDITOR' } });
  await api1.ok('POST', `/documents/${D}/permissions`, { token: alice.token, body: { user_id: dave.user_id, role: 'EDITOR' } });
  await api1.ok('POST', `/documents/${D}/permissions`, { token: alice.token, body: { user_id: carol.user_id, role: 'VIEWER' } });
  const notes = await api2.ok('GET', '/me/notifications', { token: bob.token });
  assert.equal(notes[0].type, 'SHARED');
  ok(`document ${D}; Bob & Dave EDITOR, Carol VIEWER; Bob notified "${notes[0].title}" was shared`);
  const r = await api2.call('GET', `/documents/${D}`, { token: (await api1.ok('POST', '/users', { body: { name: 'Mallory' } })).token });
  assert.equal(r.status, 404);
  ok('a stranger gets 404 (existence not leaked)');

  step('One owner per document: the second server redirects');
  const A = await client(alice, D);
  const owner = (await api2.ok('GET', `/documents/${D}`, { token: bob.token })).collaboration_server;
  const other = owner === 'collab-1' ? 'ws://localhost:8092/collab' : 'ws://localhost:8091/collab';
  const B = await client(bob, D, { endpoint: other }); // deliberately connect to the wrong server
  assert.equal(B.stats.redirects, 1);
  ok(`${owner} owns the document; Bob connected to the other server, got REDIRECT, rejoined the owner`);

  step('Send operations, not documents');
  A.insert(0, 'Hello World');
  await waitFor('B sees text', () => B.text === 'Hello World');
  A.insert(6, 'Beautiful ');
  await waitFor('converged', () => converged(A, B));
  assert.equal(B.text, 'Hello Beautiful World');
  const log = await api1.ok('GET', `/documents/${D}/operations`, { token: alice.token });
  assert.equal(log.at(-1).description, 'INSERT(6,"Beautiful ")');
  ok(`Bob sees "${B.text}"; the wire/log carried only INSERT(6,"Beautiful ")`);

  step('Doc example 1: Alice and Bob both INSERT at position 0 at the same moment');
  A.delete(0, A.text.length);
  A.insert(0, 'Hello');
  await waitFor('reset', () => converged(A, B) && B.text === 'Hello');
  A.insert(0, 'A');
  B.insert(0, 'B'); // neither has seen the other's edit
  await waitFor('converged', () => converged(A, B));
  assert.ok(['ABHello', 'BAHello'].includes(A.text));
  ok(`both converge to "${A.text}" (server order decides; OT shifted the later insert by 1)`);

  step('Doc example 2: Alice INSERT(0,"A") while Bob DELETE(0,1) (the "H")');
  A.delete(0, A.text.length);
  A.insert(0, 'Hello');
  await waitFor('reset', () => converged(A, B) && B.text === 'Hello');
  A.insert(0, 'A');
  B.delete(0, 1);
  await waitFor('converged', () => converged(A, B));
  assert.equal(A.text, 'Aello');
  ok('both show "Aello": Bob\'s delete was transformed to DELETE(1,1), so it still removed the H');

  step('Concurrency: 3 editors x 150 random keystrokes each, all at once');
  const Dv = await client(dave, D);
  const editors = [A, B, Dv];
  let seed = 7;
  const rnd = (n) => ((seed = (seed * 1103515245 + 12345) % 2 ** 31) >>> 16) % n; // high bits: low LCG bits cycle fast
  await Promise.all(editors.map(async (c) => {
    for (let i = 0; i < 150; i++) {
      const len = c.text.length;
      if (len > 0 && rnd(3) === 0) c.delete(rnd(len), 1);
      else c.insert(rnd(len + 1), 'abcdefgh'[rnd(8)]);
      if (i % 10 === 0) await sleep(rnd(15));
    }
  }));
  await waitFor('3 editors converge', () => converged(...editors), 30_000);
  const live = await api1.ok('GET', `/documents/${D}/content`, { token: alice.token });
  assert.equal(live.content, A.text);
  ok(`450 concurrent edits -> all 3 clients identical (${A.text.length} chars, sequence ${A.revision}); server agrees`);
  ok(`client stats: ${JSON.stringify(A.stats)}`);

  step('Idempotency: the same operation_id sent twice is applied once');
  const raw = await rawJoin(alice.token, D, A.endpoint);
  const opId = randomUUID();
  const base = raw.joined.current_sequence;
  const len = raw.joined.content.length;
  const msg = { type: 'OPERATION', document_id: D, operation_id: opId, base_version: base, operation: TextOperation.insertAt(len, 0, '!').toJSON() };
  raw.ws.send(JSON.stringify(msg));
  raw.ws.send(JSON.stringify(msg));
  const acks = await waitFor('2 acks', () => { const a = raw.inbox.filter((m) => m.operation_id === opId); return a.length === 2 && a; });
  assert.equal(acks[0].server_sequence, acks[1].server_sequence);
  assert.equal(acks[1].duplicate, true);
  await waitFor('A converged', () => converged(A, B, Dv));
  assert.equal([...A.text].filter((ch) => ch === '!').length, 1);
  raw.ws.close();
  ok(`second copy -> OPERATION_ACCEPTED {server_sequence: ${acks[1].server_sequence}, duplicate: true}; one "!" in the document`);

  step('Lost ACK: the server applied the op but the client never heard back');
  B.dropNextAck = true;
  B.insert(0, '[lost-ack]');
  await waitFor('B reconnected & synced', () => converged(A, B, Dv) && B.stats.reconnects > 0, 15_000);
  assert.equal(A.text.split('[lost-ack]').length - 1, 1);
  ok('after reconnect the missed ops contained Bob\'s own operation_id -> treated as the ACK, not re-applied');

  step('Viewer is read-only (enforced by the server, not just the UI)');
  const C = await client(carol, D);
  assert.equal(C.text, A.text);
  assert.throws(() => C.insert(0, 'x'), /read-only/);
  const rawC = await rawJoin(carol.token, D, A.endpoint);
  rawC.ws.send(JSON.stringify({ type: 'OPERATION', document_id: D, operation_id: randomUUID(), base_version: rawC.joined.current_sequence, operation: TextOperation.insertAt(rawC.joined.content.length, 0, 'hack').toJSON() }));
  const denied = await waitFor('denied', () => rawC.inbox.find((m) => m.code === 'READ_ONLY'));
  rawC.ws.close();
  ok(`Carol sees the document live; a hand-crafted op from her -> ERROR ${denied.code}`);

  step('Presence: cursors are broadcast and shifted by remote edits');
  A.setCursor(5);
  const seen = await waitFor('B sees cursor', () => [...B.remoteCursors.values()].find((p) => p.name === 'Alice' && p.cursor === 5));
  B.insert(0, 'XYZ');
  await waitFor('converged', () => converged(A, B, Dv));
  assert.equal([...B.remoteCursors.values()].find((p) => p.name === 'Alice').cursor, 8);
  assert.equal(A.cursor, 8);
  ok(`Bob sees Alice's ${seen.color} cursor at 5; after Bob typed "XYZ" before it, it is at 8 on both screens`);

  step('Offline editing: Bob keeps typing with no connection');
  B.goOffline();
  await sleep(100);
  B.insert(0, '<offline-1>');
  B.insert(B.text.length, '<offline-2>');
  A.insert(Math.floor(A.text.length / 2), '<alice-meanwhile>');
  assert.ok(B.pending > 0);
  ok(`${B.pending} pending op(s) composed locally while offline; Alice edited concurrently`);
  await B.goOnline();
  await waitFor('converged after reconnect', () => converged(A, B, Dv), 15_000);
  for (const s of ['<offline-1>', '<offline-2>', '<alice-meanwhile>']) assert.ok(A.text.includes(s), s);
  ok('on reconnect Bob fetched the missed ops, rebased his edits, sent them: everyone has all three edits');

  step('Version history: checkpoint, keep editing, view old version, restore (via the NON-owner server)');
  const v1 = await api1.ok('POST', `/documents/${D}/versions`, { token: alice.token, body: { name: 'Draft 1' } });
  const draft1 = A.text;
  A.insert(0, 'LATER EDIT ');
  await waitFor('converged', () => converged(A, B, Dv));
  const old = await api1.ok('GET', `/documents/${D}/versions/${v1.version_id}`, { token: bob.token });
  assert.equal(old.content, draft1);
  ok(`"Draft 1" @ seq ${v1.sequence} rebuilt from ${old.rebuilt_from}`);
  const nonOwnerApi = owner === 'collab-1' ? api2 : api1;
  const restored = await nonOwnerApi.ok('POST', `/documents/${D}/restore`, { token: bob.token, body: { version_id: v1.version_id } });
  await waitFor('everyone restored', () => converged(A, B, Dv, C) && A.text === draft1);
  assert.ok(restored.server_sequence > v1.sequence);
  ok(`restore = new revision seq ${restored.server_sequence} (307 to the owner, broadcast to all open editors); history after Draft 1 kept`);

  step('Revoking access takes effect immediately');
  const revoked = new Promise((res) => Dv.once('server_error', (e) => e.code === 'ACCESS_REVOKED' && res(e)));
  await api2.ok('DELETE', `/documents/${D}/permissions/${dave.user_id}`, { token: alice.token });
  await revoked;
  await waitFor('dave disconnected', () => !Dv.connected);
  ok('Dave\'s live session got ACCESS_REVOKED and was closed (Redis ACL event -> owner session)');

  step('Snapshots: the log is not replayed from zero');
  const db = new pg.Client({ connectionString: DB });
  await db.connect();
  const snaps = (await db.query('SELECT sequence FROM document_snapshots WHERE document_id = $1 ORDER BY sequence', [D])).rows.map((x) => Number(x.sequence));
  assert.ok(snaps.length >= 1);
  const fromDb = await (owner === 'collab-1' ? api2 : api1).ok('GET', `/documents/${D}/content`, { token: alice.token });
  assert.equal(fromDb.content, A.text);
  ok(`snapshots at ${snaps.slice(-4).join(', ')}...; non-owner rebuilt the text from ${fromDb.source} and it matches`);

  step('Fencing: a zombie owner cannot write after ownership moved');
  const epochBefore = Number((await db.query('SELECT owner_epoch FROM documents WHERE document_id = $1', [D])).rows[0].owner_epoch);
  await db.query('UPDATE documents SET owner_epoch = owner_epoch + 1 WHERE document_id = $1', [D]); // "another server took over"
  const textBefore = A.text;
  A.insert(0, '[after-fence]');
  await waitFor('recovered', () => converged(A, B, C) && A.text.startsWith('[after-fence]'), 20_000);
  assert.equal(A.text, `[after-fence]${textBefore}`);
  const opsWithOldEpoch = (await db.query('SELECT count(*)::int AS n FROM document_operations WHERE document_id = $1 AND owner_epoch > $2', [D, epochBefore])).rows[0].n;
  assert.ok(opsWithOldEpoch >= 1);
  ok(`write under stale epoch ${epochBefore} rejected by the DB fence -> session abandoned -> clients rejoined -> op resent once under the new epoch`);

  step('Failover: kill the owner server mid-session');
  const ownerNow = (await api1.call('GET', `/documents/${D}`, { token: alice.token })).body.collaboration_server;
  const ownerSvc = ownerNow; // compose service names match server ids
  execSync(`docker compose kill ${ownerSvc}`, { cwd: COMPOSE_DIR, stdio: 'ignore' });
  ok(`docker compose kill ${ownerSvc} (no graceful shutdown, lease left to expire)`);
  A.insert(0, '[during-outage-A]');
  B.insert(B.text.length, '[during-outage-B]');
  await waitFor('new owner, converged', () => converged(A, B, C)
    && A.text.includes('[during-outage-A]') && A.text.includes('[during-outage-B]'), 40_000);
  const survivor = ownerSvc === 'collab-1' ? api2 : api1; // the killed server's API is down too
  const newOwner = (await survivor.ok('GET', `/documents/${D}`, { token: alice.token })).collaboration_server;
  const epochAfter = Number((await db.query('SELECT owner_epoch FROM documents WHERE document_id = $1', [D])).rows[0].owner_epoch);
  ok(`lease expired -> ${newOwner} took over (epoch ${epochAfter}), rebuilt from snapshot + tail; edits made during the outage were kept`);
  const finalDb = await survivor.ok('GET', `/documents/${D}/content`, { token: alice.token });
  assert.equal(finalDb.content, A.text);
  const seqs = (await db.query('SELECT sequence FROM document_operations WHERE document_id = $1 ORDER BY sequence', [D])).rows.map((x) => Number(x.sequence));
  assert.deepEqual(seqs, Array.from({ length: seqs.length }, (_, i) => i + 1));
  ok(`durable log: sequences 1..${seqs.length} with no gaps or duplicates; stored text == every client's text`);
  await db.end();
  execSync(`docker compose start ${ownerSvc}`, { cwd: COMPOSE_DIR, stdio: 'ignore' });

  console.log(`\n  Final document (${A.text.length} chars, sequence ${A.revision}): ${JSON.stringify(A.text.slice(0, 70))}...`);
  console.log('\n\x1b[32m\x1b[1mAll scenarios passed.\x1b[0m');
}

main().then(() => {
  for (const c of clients) c.close();
  process.exit(0);
}).catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.stack ?? err.message);
  for (const c of clients) c.close();
  process.exit(1);
});
