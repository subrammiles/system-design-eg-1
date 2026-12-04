// Consistent hashing with virtual nodes.
//
// Keys and nodes are hashed onto the same circle (0 .. 2^32-1). A key belongs to the first node
// found walking clockwise from its position, and is replicated on the next N-1 DISTINCT nodes:
// its "preference list".
//
// Why not hash(key) % nodeCount? Adding a 6th node would move ~5/6 of all keys. On a ring it
// moves only ~1/6: the keys between the new node's positions and their predecessors.
//
// Why virtual nodes? With one position per node, the arcs (and the load) are very uneven, and
// when a node dies ALL its load lands on a single neighbour. With ~100 positions per node, each
// node owns many small arcs: load is even, and a dead node's load is spread over all the others.
import { createHash } from 'node:crypto';

export function hash32(s) {
  return createHash('md5').update(s).digest().readUInt32BE(0);
}

export class Ring {
  constructor(nodes, vnodes = 100) {
    this.nodes = [...nodes];
    this.tokens = [];
    for (const node of nodes) {
      for (let i = 0; i < vnodes; i++) this.tokens.push({ pos: hash32(`${node}#${i}`), node });
    }
    this.tokens.sort((a, b) => a.pos - b.pos);
  }

  /** Index of the first token clockwise from a position (binary search). */
  firstIndex(pos) {
    let lo = 0; let hi = this.tokens.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (this.tokens[mid].pos < pos) lo = mid + 1; else hi = mid;
    }
    return lo % this.tokens.length;
  }

  /** ALL physical nodes, in the order a key walks the ring. The first N are its replicas. */
  walk(key) {
    const out = [];
    const seen = new Set();
    let i = this.firstIndex(hash32(key));
    while (out.length < this.nodes.length) {
      const { node } = this.tokens[i];
      if (!seen.has(node)) { seen.add(node); out.push(node); }
      i = (i + 1) % this.tokens.length;
    }
    return out;
  }

  preferenceList(key, n) {
    return this.walk(key).slice(0, n);
  }
}

/**
 * Sloppy quorum: pick where to send a key's replicas given which nodes are alive.
 * Healthy nodes of the preference list get the data normally. For each DEAD one, the next healthy
 * node further along the ring stands in and keeps the data as a hint for the dead node
 * (hinted handoff), so writes keep succeeding while a node is down.
 * @returns {Array<{node: string, hintFor?: string}>}
 */
export function replicaTargets(ring, key, n, isAlive) {
  const order = ring.walk(key);
  const top = order.slice(0, n);
  const fallbacks = order.slice(n).filter(isAlive);
  const targets = top.filter(isAlive).map((node) => ({ node }));
  for (const dead of top.filter((node) => !isAlive(node))) {
    const standIn = fallbacks.shift();
    if (standIn) targets.push({ node: standIn, hintFor: dead });
  }
  return targets;
}
