import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Trie, TrieSnapshot } from '../src/shared/trie.js';

function corpus(n) {
  let seed = 3;
  const rnd = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  const letters = 'abcde ';
  const out = new Map();
  while (out.size < n) {
    const len = 1 + Math.floor(rnd() * 8);
    let q = '';
    for (let i = 0; i < len; i++) q += letters[Math.floor(rnd() * letters.length)];
    q = q.trim();
    if (q) out.set(q, Math.floor(rnd() * 1000));
  }
  return out;
}

test('top-K at every prefix equals brute force (sort all matching queries)', () => {
  const data = corpus(2000);
  const trie = new Trie({ k: 5 });
  for (const [q, s] of data) trie.insert(q, s);
  const snap = new TrieSnapshot(trie.finalize().serialize({ version: 1 }));
  const prefixes = new Set([...data.keys()].flatMap((q) => [...q].map((_, i) => q.slice(0, i + 1))));
  for (const p of prefixes) {
    const expected = [...data].filter(([q]) => q.startsWith(p))
      .sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1)).slice(0, 5).map(([q]) => q);
    assert.deepEqual(snap.suggest(p).map((x) => x.query), expected, `prefix "${p}"`);
  }
});

test('unknown prefix -> no suggestions; limit is respected', () => {
  const trie = new Trie({ k: 3 });
  ['how to cook', 'how to code', 'how to cry', 'how old'].forEach((q, i) => trie.insert(q, 10 - i));
  const snap = new TrieSnapshot(trie.finalize().serialize());
  assert.deepEqual(snap.suggest('xyz'), []);
  assert.deepEqual(snap.suggest('how to c').map((s) => s.query), ['how to cook', 'how to code', 'how to cry']);
  assert.equal(snap.suggest('how', 2).length, 2);
});

test('queries longer than maxPrefixLen are still suggested for their prefixes', () => {
  const trie = new Trie({ k: 3, maxPrefixLen: 5 });
  trie.insert('abcdefghij', 5);
  trie.insert('abcdexyz', 3);
  const snap = new TrieSnapshot(trie.finalize().serialize());
  assert.deepEqual(snap.suggest('abc').map((s) => s.query), ['abcdefghij', 'abcdexyz']);
  assert.deepEqual(snap.suggest('abcde').map((s) => s.query), ['abcdefghij', 'abcdexyz']);
});
