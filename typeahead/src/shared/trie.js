// Trie with the top-K suggestions PRECOMPUTED at every node.
//
//   suggest("how to c")  ->  walk 8 nodes  ->  return node.top   (O(prefix length), no search)
//
// A plain trie would have to visit every query under the prefix and sort them on each keystroke:
// under "h" that is a big part of the whole corpus. Here that work happens once, offline, when
// the trie is built; serving is just a walk. The cost is memory (K entries per node) and
// freshness (suggestions change only when a new trie is built).
//
// Serialized form (stored in Redis, gzipped, loaded by every suggest server):
//   { version, builtAt, k, q: [query strings], s: [scores], root: { t: [query indexes], c: { char: node } } }

export class Trie {
  constructor({ k = 10, maxPrefixLen = 30 } = {}) {
    this.k = k;
    this.maxPrefixLen = maxPrefixLen;
    this.queries = [];
    this.scores = [];
    this.root = { c: {}, t: [] };
  }

  insert(query, score) {
    const idx = this.queries.push(query) - 1;
    this.scores.push(score);
    let node = this.root;
    for (const ch of query.slice(0, this.maxPrefixLen)) node = node.c[ch] ??= { c: {}, t: [] };
    node.own = [...(node.own ?? []), idx]; // queries ending here (or truncated here)
  }

  /** Bottom-up: each node's top-K = best K of its own queries and its children's top-K. */
  finalize() {
    const rank = (a, b) => this.scores[b] - this.scores[a] || (this.queries[a] < this.queries[b] ? -1 : 1);
    const visit = (node) => {
      const cand = [...(node.own ?? [])];
      for (const child of Object.values(node.c)) cand.push(...visit(child));
      node.t = cand.sort(rank).slice(0, this.k);
      delete node.own;
      return node.t;
    };
    visit(this.root);
    return this;
  }

  serialize(meta = {}) {
    return JSON.stringify({ ...meta, k: this.k, q: this.queries, s: this.scores, root: this.root });
  }
}

/** Read-only view over a serialized trie, as loaded by a suggest server. */
export class TrieSnapshot {
  constructor(json) {
    Object.assign(this, typeof json === 'string' ? JSON.parse(json) : json);
  }

  suggest(prefix, limit = this.k) {
    let node = this.root;
    for (const ch of prefix) {
      node = node.c[ch];
      if (!node) return [];
    }
    return node.t.slice(0, limit).map((i) => ({ query: this.q[i], score: this.s[i] }));
  }

  get size() {
    return this.q.length;
  }
}
