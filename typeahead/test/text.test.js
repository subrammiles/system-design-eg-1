import { test } from 'node:test';
import assert from 'node:assert/strict';
import { decayedScore, isBlocked, normalize, normalizeQuery } from '../src/shared/text.js';

test('normalization: case, spacing, punctuation, unicode', () => {
  assert.equal(normalizeQuery('  How   TO cook?!  '), 'how to cook');
  assert.equal(normalize('how '), 'how ', 'a prefix keeps its trailing space: "how " != "howl"');
  assert.equal(normalizeQuery('Ｃａｆé'), 'café', 'NFKC folds full-width characters');
  assert.equal(normalizeQuery("don't-stop"), "don't-stop");
});

test('blocklist matches whole words only', () => {
  const bl = new Set(['pirated']);
  assert.equal(isBlocked('download pirated movies', bl), true);
  assert.equal(isBlocked('pirates of the caribbean', bl), false);
});

test('time decay: recent searches count more; an old fad fades', () => {
  const today = Date.UTC(2026, 0, 31);
  const day = (n) => today - n * 86_400_000;
  const steady = Array.from({ length: 30 }, (_, d) => ({ day: day(d), count: 30 })); // 900 total
  const fad = [{ day: day(25), count: 900 }];                                         // 900 total
  assert.ok(decayedScore(steady, today, 7) > 3 * decayedScore(fad, today, 7), "same total searches: the steady query scores ~4x the 25-day-old fad");
  assert.equal(decayedScore([{ day: day(7), count: 100 }], today, 7), 50, 'half-life: 7 days old = half weight');
});
