// Operational Transformation for plain text.
//
// An operation walks the WHOLE document as a list of components:
//   retain(n)     keep the next n characters      (positive integer)
//   insert(str)   insert text here                (string)
//   delete(n)     remove the next n characters    (negative integer)
// e.g. on "Hello World":  [6, "Beautiful ", 5]  ==  INSERT(position=6, "Beautiful ")
//
// Three functions make collaboration work:
//   apply(doc, op)        -> new document
//   compose(a, b)         -> one op equivalent to a then b  (batch pending keystrokes)
//   transform(a, b)       -> [a', b'] with  apply(apply(S, a), b') === apply(apply(S, b), a')
//                            "a" wins ties: if both insert at the same spot, a's text goes first.
//
// Because every op covers the whole document (baseLength), a malformed or stale op is
// detected instead of silently corrupting text.

export class OTError extends Error {}

const isRetain = (c) => typeof c === 'number' && c > 0;
const isDelete = (c) => typeof c === 'number' && c < 0;
const isInsert = (c) => typeof c === 'string';

export class TextOperation {
  constructor() {
    this.ops = [];
    this.baseLength = 0;   // length of the document this op applies to
    this.targetLength = 0; // length after applying it
  }

  retain(n) {
    if (!Number.isInteger(n) || n < 0) throw new OTError('retain expects a non-negative integer');
    if (n === 0) return this;
    this.baseLength += n;
    this.targetLength += n;
    if (isRetain(this.ops.at(-1))) this.ops[this.ops.length - 1] += n;
    else this.ops.push(n);
    return this;
  }

  insert(str) {
    if (typeof str !== 'string') throw new OTError('insert expects a string');
    if (str === '') return this;
    this.targetLength += str.length;
    const ops = this.ops;
    if (isInsert(ops.at(-1))) {
      ops[ops.length - 1] += str;
    } else if (isDelete(ops.at(-1))) {
      // Canonical form: insert before delete (so equal ops have equal representations).
      if (isInsert(ops.at(-2))) ops[ops.length - 2] += str;
      else {
        ops.push(ops[ops.length - 1]);
        ops[ops.length - 2] = str;
      }
    } else {
      ops.push(str);
    }
    return this;
  }

  delete(n) {
    if (typeof n === 'string') n = n.length;
    if (!Number.isInteger(n) || n < 0) throw new OTError('delete expects a non-negative integer');
    if (n === 0) return this;
    this.baseLength += n;
    if (isDelete(this.ops.at(-1))) this.ops[this.ops.length - 1] -= n;
    else this.ops.push(-n);
    return this;
  }

  isNoop() {
    return this.ops.length === 0 || (this.ops.length === 1 && isRetain(this.ops[0]));
  }

  apply(doc) {
    if (doc.length !== this.baseLength) {
      throw new OTError(`operation expects a document of length ${this.baseLength}, got ${doc.length}`);
    }
    const out = [];
    let i = 0;
    for (const c of this.ops) {
      if (isRetain(c)) {
        out.push(doc.slice(i, i + c));
        i += c;
      } else if (isInsert(c)) {
        out.push(c);
      } else {
        i -= c;
      }
    }
    return out.join('');
  }

  toJSON() {
    return this.ops;
  }

  static fromJSON(ops) {
    if (!Array.isArray(ops)) throw new OTError('operation must be an array');
    const op = new TextOperation();
    for (const c of ops) {
      if (isRetain(c)) op.retain(c);
      else if (isInsert(c)) op.insert(c);
      else if (isDelete(c)) op.delete(-c);
      else throw new OTError(`invalid operation component ${JSON.stringify(c)}`);
    }
    return op;
  }

  equals(other) {
    return this.baseLength === other.baseLength && JSON.stringify(this.ops) === JSON.stringify(other.ops);
  }

  // Convenience builders in the "INSERT(position, text)" style used by the design doc.
  static insertAt(docLength, position, text) {
    if (position < 0 || position > docLength) throw new OTError('insert position out of range');
    return new TextOperation().retain(position).insert(text).retain(docLength - position);
  }

  static deleteAt(docLength, position, count) {
    if (position < 0 || count < 0 || position + count > docLength) throw new OTError('delete range out of range');
    return new TextOperation().retain(position).delete(count).retain(docLength - position - count);
  }

  /** Human-readable form, e.g. INSERT(6,"Beautiful ") or DELETE(0,1). */
  describe() {
    const parts = [];
    let pos = 0;
    for (const c of this.ops) {
      if (isRetain(c)) pos += c;
      else if (isInsert(c)) parts.push(`INSERT(${pos},${JSON.stringify(c)})`);
      else {
        parts.push(`DELETE(${pos},${-c})`);
      }
    }
    return parts.join(' ') || 'NOOP';
  }
}

/** a then b, as a single operation. Used to batch a client's pending keystrokes. */
export function compose(a, b) {
  if (a.targetLength !== b.baseLength) throw new OTError('compose: a.targetLength must equal b.baseLength');
  const out = new TextOperation();
  const A = a.ops;
  const B = b.ops;
  let i = 0;
  let j = 0;
  let x = A[i++];
  let y = B[j++];
  for (;;) {
    if (x === undefined && y === undefined) break;
    if (isDelete(x)) { out.delete(-x); x = A[i++]; continue; }
    if (isInsert(y)) { out.insert(y); y = B[j++]; continue; }
    if (x === undefined || y === undefined) throw new OTError('compose: operations do not line up');

    if (isRetain(x) && isRetain(y)) {
      if (x > y) { out.retain(y); x -= y; y = B[j++]; }
      else if (x === y) { out.retain(x); x = A[i++]; y = B[j++]; }
      else { out.retain(x); y -= x; x = A[i++]; }
    } else if (isInsert(x) && isDelete(y)) {
      if (x.length > -y) { x = x.slice(-y); y = B[j++]; }
      else if (x.length === -y) { x = A[i++]; y = B[j++]; }
      else { y += x.length; x = A[i++]; }
    } else if (isInsert(x) && isRetain(y)) {
      if (x.length > y) { out.insert(x.slice(0, y)); x = x.slice(y); y = B[j++]; }
      else if (x.length === y) { out.insert(x); x = A[i++]; y = B[j++]; }
      else { out.insert(x); y -= x.length; x = A[i++]; }
    } else if (isRetain(x) && isDelete(y)) {
      if (x > -y) { out.delete(-y); x += y; y = B[j++]; }
      else if (x === -y) { out.delete(-y); x = A[i++]; y = B[j++]; }
      else { out.delete(x); y += x; x = A[i++]; }
    } else {
      throw new OTError('compose: unreachable');
    }
  }
  return out;
}

/**
 * Concurrent ops a and b (both against the same document) -> [a', b'].
 * Ties (both insert at the same position): a's insert goes first.
 */
export function transform(a, b) {
  if (a.baseLength !== b.baseLength) throw new OTError('transform: operations must have the same base length');
  const a2 = new TextOperation();
  const b2 = new TextOperation();
  const A = a.ops;
  const B = b.ops;
  let i = 0;
  let j = 0;
  let x = A[i++];
  let y = B[j++];
  for (;;) {
    if (x === undefined && y === undefined) break;
    if (isInsert(x)) { a2.insert(x); b2.retain(x.length); x = A[i++]; continue; }
    if (isInsert(y)) { a2.retain(y.length); b2.insert(y); y = B[j++]; continue; }
    if (x === undefined || y === undefined) throw new OTError('transform: operations do not line up');

    if (isRetain(x) && isRetain(y)) {
      const m = Math.min(x, y);
      a2.retain(m);
      b2.retain(m);
      if (x > y) { x -= y; y = B[j++]; } else if (x === y) { x = A[i++]; y = B[j++]; } else { y -= x; x = A[i++]; }
    } else if (isDelete(x) && isDelete(y)) {
      // Both deleted the same text: it is gone once, neither re-deletes it.
      if (-x > -y) { x -= y; y = B[j++]; } else if (x === y) { x = A[i++]; y = B[j++]; } else { y -= x; x = A[i++]; }
    } else if (isDelete(x) && isRetain(y)) {
      const m = Math.min(-x, y);
      a2.delete(m);
      if (-x > y) { x += y; y = B[j++]; } else if (-x === y) { x = A[i++]; y = B[j++]; } else { y += x; x = A[i++]; }
    } else if (isRetain(x) && isDelete(y)) {
      const m = Math.min(x, -y);
      b2.delete(m);
      if (x > -y) { x += y; y = B[j++]; } else if (x === -y) { x = A[i++]; y = B[j++]; } else { y += x; x = A[i++]; }
    } else {
      throw new OTError('transform: unreachable');
    }
  }
  return [a2, b2];
}

/** Shift a cursor/selection index through an operation (for remote cursors). */
export function transformIndex(index, op) {
  let result = index;
  let pos = 0;
  for (const c of op.ops) {
    if (pos > index) break;
    if (isRetain(c)) pos += c;
    else if (isInsert(c)) result += c.length;
    else {
      result -= Math.min(-c, index - pos);
      pos -= c;
    }
  }
  return Math.max(0, result);
}
