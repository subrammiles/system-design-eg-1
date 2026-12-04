// Vector clocks: detect whether two versions of a value are ordered or CONCURRENT.
//
// A clock is { nodeId: counter }. Each write is stamped by the node that coordinated it, on top
// of the clock the client read (the "context").
//   a <= b on every entry          -> a happened before b: b replaces a
//   neither dominates the other    -> concurrent writes: keep BOTH as "siblings"
// Last-write-wins by wall clock would silently drop one of two concurrent writes (and clocks drift).
// Here the conflict is kept and handed to the client, who knows how to merge (e.g. union of carts).

export function compare(a, b) {
  let aBigger = false; let bBigger = false;
  for (const k of new Set([...Object.keys(a), ...Object.keys(b)])) {
    const x = a[k] ?? 0; const y = b[k] ?? 0;
    if (x > y) aBigger = true;
    if (y > x) bBigger = true;
  }
  if (aBigger && bBigger) return 'concurrent';
  if (aBigger) return 'after';
  if (bBigger) return 'before';
  return 'equal';
}

export function merge(...clocks) {
  const out = {};
  for (const c of clocks) for (const [k, v] of Object.entries(c ?? {})) out[k] = Math.max(out[k] ?? 0, v);
  return out;
}

/**
 * Keep only versions not dominated by another. The result is one version, or several
 * concurrent siblings. Versions: { value, vc, deleted? }
 */
export function reconcile(versions) {
  const out = [];
  for (const v of versions) {
    if (out.some((o) => ['after', 'equal'].includes(compare(o.vc, v.vc)))) continue; // already covered
    for (let i = out.length - 1; i >= 0; i--) if (compare(v.vc, out[i].vc) === 'after') out.splice(i, 1);
    out.push(v);
  }
  return out;
}

/** True if `have` already contains everything in `want` (no repair needed). */
export function covers(have, want) {
  return want.every((w) => have.some((h) => ['after', 'equal'].includes(compare(h.vc, w.vc))));
}

export const encodeContext = (vc) => Buffer.from(JSON.stringify(vc)).toString('base64url');
export const decodeContext = (s) => (s ? JSON.parse(Buffer.from(s, 'base64url').toString()) : {});
