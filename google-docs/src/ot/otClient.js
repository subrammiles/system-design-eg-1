// Client-side OT state machine: optimistic UI + pending buffer + rebasing.
//
//   visible document = confirmed server state + pending local ops
//
// States (at most ONE op in flight, so its base_version is always well defined):
//   Synchronized            nothing pending
//   AwaitingConfirm(f)      op f sent, waiting for its ACK
//   AwaitingWithBuffer(f,b) f in flight; later keystrokes composed into b
//
// Local edit  -> applied to the screen immediately (no waiting on the server)
// Remote op   -> transformed past f (and b) so it lands correctly in the local text, and f/b
//                are rebased past it so they still mean what the user intended
// ACK of f    -> send b (if any) with the new base_version
import { compose, transform } from './textOperation.js';

export class OtClient {
  /**
   * @param {number} revision      last server sequence included in the local document
   * @param {object} hooks
   * @param {(op, baseVersion) => void} hooks.send       transmit an op to the server
   * @param {(op) => void}               hooks.applyRemote apply a (transformed) remote op locally
   */
  constructor(revision, { send, applyRemote }) {
    this.revision = revision;
    this.inflight = null;
    this.buffer = null;
    this.send = send;
    this.applyRemote = applyRemote;
  }

  get state() {
    if (!this.inflight) return 'synchronized';
    return this.buffer ? 'awaitingWithBuffer' : 'awaitingConfirm';
  }

  /** The user edited the document (already applied to the local text). */
  applyLocal(op) {
    if (!this.inflight) {
      this.inflight = op;
      this.send(op, this.revision);
    } else if (!this.buffer) {
      this.buffer = op;
    } else {
      this.buffer = compose(this.buffer, op);
    }
  }

  /** Server accepted our in-flight op as sequence `seq`. */
  ack(seq) {
    if (!this.inflight) throw new Error('ack with nothing in flight');
    this.revision = seq;
    this.inflight = this.buffer;
    this.buffer = null;
    if (this.inflight) this.send(this.inflight, this.revision);
  }

  /** Another user's op, accepted by the server as sequence `seq`. */
  applyServer(op, seq) {
    let remote = op;
    if (this.inflight) {
      // Server ops are "a" (they were accepted before ours): same tie rule as the server.
      [remote, this.inflight] = transform(remote, this.inflight);
      if (this.buffer) [remote, this.buffer] = transform(remote, this.buffer);
    }
    this.revision = seq;
    this.applyRemote(remote);
    return remote;
  }

  /** After reconnecting: re-send the in-flight op (same operation, possibly rebased). */
  resend() {
    if (this.inflight) this.send(this.inflight, this.revision);
  }
}
