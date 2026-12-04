// Query normalization, blocklist and time-decayed popularity.

/** "  How   TO cook?! " -> "how to cook". Same normalization when logging AND when suggesting. */
export function normalize(raw) {
  return String(raw ?? '')
    .normalize('NFKC')
    .toLowerCase()
    .replace(/[^\p{L}\p{N}' -]+/gu, ' ')
    .replace(/\s+/g, ' ')
    .trimStart()
    .slice(0, 100);
}

/** For complete queries (logging): also trim the end. A prefix keeps its trailing space ("how "). */
export const normalizeQuery = (raw) => normalize(raw).trim();

/** Blocked if any word is on the blocklist. Checked at build time AND at serve time. */
export function isBlocked(query, blocklist) {
  return query.split(' ').some((w) => blocklist.has(w));
}

/**
 * Popularity with exponential time decay: a search `age` days old counts 0.5^(age / halfLife).
 * Raw all-time counts would keep last year's trends on top forever; a pure "last hour" count
 * would be noisy. Decay favours recent searches while remembering steady favourites.
 */
export function decayedScore(dailyCounts, today, halfLifeDays) {
  let score = 0;
  for (const { day, count } of dailyCounts) {
    const age = (today - day) / 86_400_000;
    score += count * 0.5 ** (age / halfLifeDays);
  }
  return Math.round(score * 100) / 100;
}
