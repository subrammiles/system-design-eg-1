// Authoritative document state for ONE document (lives on the document's owner server).
//
// A client op carries base_version = the server sequence its author had seen. If other ops
// were accepted since then, it is transformed against each of them in sequence order, then
// applied and given the next sequence number. Earlier-accepted ops win insert ties, which is
// why "A at 0" (accepted first) + "B at 0" (based on the old version) gives "ABHello".
import { OTError, TextOperation, transform } from './textOperation.js';

export class OtDocument {
  /**
   * @param {string} content       document text at `version`
   * @param {number} version       sequence number of the last op included in `content`
   * @param {Array<{seq: number, op: TextOperation}>} tail  recent accepted ops (ascending, ending at `version`)
   */
  constructor(content, version, tail = []) {
    this.content = content;
    this.version = version;
    this.history = tail; // ring of recent ops for transforming stale clients
  }

  get historyStart() {
    // Lowest base_version we can transform from without loading older ops.
    return this.history.length ? this.history[0].seq - 1 : this.version;
  }

  /**
   * Transform `op` (created against `baseVersion`) up to the current version.
   * @param {(fromSeq: number, toSeq: number) => Array<{seq, op}>} [olderOps] fetch ops not in memory
   */
  rebase(op, baseVersion, olderOps) {
    if (!Number.isInteger(baseVersion) || baseVersion < 0 || baseVersion > this.version) {
      throw new OTError(`base_version ${baseVersion} is not between 0 and ${this.version}`);
    }
    let concurrent;
    if (baseVersion >= this.historyStart) {
      concurrent = this.history.filter((h) => h.seq > baseVersion);
    } else {
      if (!olderOps) throw new OTError(`base_version ${baseVersion} is too old`);
      concurrent = olderOps(baseVersion + 1, this.version);
    }
    let rebased = op;
    for (const h of concurrent) {
      // h was accepted first: it is "a" so it wins ties.
      rebased = transform(h.op, rebased)[1];
    }
    if (rebased.baseLength !== this.content.length) {
      throw new OTError(`operation does not fit the document (expects ${rebased.baseLength} chars, document has ${this.content.length})`);
    }
    return rebased;
  }

  /** Apply an already-rebased op as the next sequence. */
  commit(op, maxHistory = 2000) {
    this.content = op.apply(this.content);
    this.version += 1;
    this.history.push({ seq: this.version, op });
    if (this.history.length > maxHistory) this.history.splice(0, this.history.length - maxHistory);
    return this.version;
  }
}

/** Rebuild content from a snapshot plus the ops after it (crash recovery / historical versions). */
export function replay(snapshotContent, ops) {
  let content = snapshotContent;
  for (const o of ops) content = TextOperation.fromJSON(o.operation ?? o.op).apply(content);
  return content;
}
