import { test } from 'node:test';
import assert from 'node:assert/strict';
import { compose, TextOperation, transform, transformIndex } from '../src/ot/textOperation.js';
import { OtDocument } from '../src/ot/otServer.js';
import { OtClient } from '../src/ot/otClient.js';

const ins = (len, pos, t) => TextOperation.insertAt(len, pos, t);
const del = (len, pos, n) => TextOperation.deleteAt(len, pos, n);

test('send operations, not documents: INSERT(6, "Beautiful ")', () => {
  const op = ins(11, 6, 'Beautiful ');
  assert.deepEqual(op.toJSON(), [6, 'Beautiful ', 5]);
  assert.equal(op.apply('Hello World'), 'Hello Beautiful World');
  assert.equal(op.describe(), 'INSERT(6,"Beautiful ")');
  assert.throws(() => op.apply('Hello'), /length 11/);
});

test('doc example 1: concurrent INSERT(0,"A") and INSERT(0,"B") -> both converge to "ABHello"', () => {
  const server = new OtDocument('Hello', 100);
  server.commit(server.rebase(ins(5, 0, 'A'), 100)); // Alice first -> v101
  const bobRebased = server.rebase(ins(5, 0, 'B'), 100); // Bob based on v100
  assert.equal(bobRebased.describe(), 'INSERT(1,"B")'); // transformed exactly like the doc
  server.commit(bobRebased);
  assert.equal(server.content, 'ABHello');
  assert.equal(server.version, 102);
});

test('doc example 2: INSERT(0,"A") vs DELETE(0,1) -> "Aello" (Bob still deletes the H)', () => {
  const server = new OtDocument('Hello', 10);
  server.commit(server.rebase(ins(5, 0, 'A'), 10));
  const bob = server.rebase(del(5, 0, 1), 10);
  assert.equal(bob.describe(), 'DELETE(1,1)');
  server.commit(bob);
  assert.equal(server.content, 'Aello');
});

test('overlapping deletes remove the text only once', () => {
  const s = 'abcdefgh';
  const a = del(8, 2, 4); // cdef
  const b = del(8, 4, 3); // efg
  const [a2, b2] = transform(a, b);
  assert.equal(b2.apply(a.apply(s)), a2.apply(b.apply(s)));
  assert.equal(b2.apply(a.apply(s)), 'abh');
});

test('compose batches keystrokes', () => {
  const doc = 'Hi';
  const k1 = ins(2, 2, ' t');
  const k2 = ins(4, 4, 'here');
  const k3 = del(8, 0, 1);
  const c = compose(compose(k1, k2), k3);
  assert.equal(c.apply(doc), 'i there');
  assert.equal(c.apply(doc), k3.apply(k2.apply(k1.apply(doc))));
});

test('transformIndex moves remote cursors correctly', () => {
  assert.equal(transformIndex(5, ins(10, 2, 'xyz')), 8);   // insert before cursor
  assert.equal(transformIndex(5, ins(10, 7, 'xyz')), 5);   // insert after cursor
  assert.equal(transformIndex(5, del(10, 1, 2)), 3);       // delete before cursor
  assert.equal(transformIndex(5, del(10, 3, 5)), 3);       // delete spanning the cursor
});

// ---- randomized property tests ----

function rng(seed) {
  let s = seed;
  return (n) => (s = (s * 1103515245 + 12345) % 2 ** 31) % n;
}
const alphabet = 'abcdefghij XYZ';
function randomOp(doc, r) {
  const op = new TextOperation();
  let left = doc.length;
  while (left > 0) {
    const n = 1 + r(Math.min(left, 5));
    const kind = r(4);
    if (kind === 0) op.delete(n);
    else op.retain(n);
    if (r(3) === 0) op.insert(alphabet[r(alphabet.length)].repeat(1 + r(3)));
    left -= n;
  }
  if (r(2) === 0) op.insert(alphabet[r(alphabet.length)]);
  return op;
}

test('TP1 property: apply(apply(S,a),b\') == apply(apply(S,b),a\') for 3,000 random pairs', () => {
  const r = rng(42);
  for (let t = 0; t < 3000; t++) {
    const s = Array.from({ length: r(20) }, () => alphabet[r(alphabet.length)]).join('');
    const a = randomOp(s, r);
    const b = randomOp(s, r);
    const [a2, b2] = transform(a, b);
    assert.equal(b2.apply(a.apply(s)), a2.apply(b.apply(s)), `S=${JSON.stringify(s)} a=${JSON.stringify(a)} b=${JSON.stringify(b)}`);
    assert.equal(compose(a, b2).apply(s), compose(b, a2).apply(s));
  }
});

/**
 * Full system simulation: one server, K clients with the real OtClient state machine,
 * FIFO channels (like WebSockets) but arbitrary interleaving of deliveries and edits.
 * At the end every client must show exactly the server's document.
 */
function simulate(seed, clients = 4, steps = 400) {
  const r = rng(seed);
  const server = new OtDocument('Hello world', 0);
  const toServer = Array.from({ length: clients }, () => []);
  const toClient = Array.from({ length: clients }, () => []);
  const docs = Array(clients).fill('Hello world');
  const cs = docs.map((_, i) => new OtClient(0, {
    send: (op, base) => toServer[i].push({ op, base }),
    applyRemote: (op) => { docs[i] = op.apply(docs[i]); },
  }));

  const deliverToServer = (i) => {
    const { op, base } = toServer[i].shift();
    const rebased = server.rebase(op, base);
    const seq = server.commit(rebased);
    for (let k = 0; k < clients; k++) toClient[k].push(k === i ? { ack: seq } : { op: rebased, seq });
  };
  const deliverToClient = (i) => {
    const m = toClient[i].shift();
    if (m.ack) cs[i].ack(m.ack);
    else cs[i].applyServer(m.op, m.seq);
  };

  for (let s = 0; s < steps; s++) {
    const i = r(clients);
    const action = r(3);
    if (action === 0) {
      const op = randomOp(docs[i], r);
      docs[i] = op.apply(docs[i]); // optimistic local echo
      cs[i].applyLocal(op);
    } else if (action === 1 && toServer[i].length) deliverToServer(i);
    else if (toClient[i].length) deliverToClient(i);
  }
  // drain
  for (;;) {
    const pending = toServer.findIndex((q) => q.length);
    if (pending >= 0) { deliverToServer(pending); continue; }
    const pc = toClient.findIndex((q) => q.length);
    if (pc >= 0) { deliverToClient(pc); continue; }
    break;
  }
  return { server, docs, cs };
}

test('convergence: 200 random sessions x 4 concurrent editors with random network interleaving', () => {
  for (let seed = 1; seed <= 200; seed++) {
    const { server, docs, cs } = simulate(seed);
    for (let i = 0; i < docs.length; i++) {
      assert.equal(docs[i], server.content, `seed ${seed}: client ${i} diverged`);
      assert.equal(cs[i].state, 'synchronized');
      assert.equal(cs[i].revision, server.version);
    }
  }
});

test('stale base_version older than the in-memory window is rejected unless older ops are provided', () => {
  const d = new OtDocument('', 0);
  for (let i = 0; i < 5; i++) d.commit(d.rebase(ins(d.content.length, d.content.length, 'x'), d.version), 3);
  assert.equal(d.historyStart, 2);
  assert.throws(() => d.rebase(ins(0, 0, 'y'), 0), /too old/);
  assert.throws(() => d.rebase(ins(0, 0, 'y'), 9), /base_version/);
});
