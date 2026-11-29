// Collaborative document client (what the browser editor does).
//
// - Optimistic local echo: edits change `text` immediately; the OtClient state machine keeps
//   at most one op in flight and composes later keystrokes into a buffer.
// - ACK + retry: every op has a client-generated operation_id; if no ACK arrives it is resent
//   with the SAME id (the server dedupes), so an edit is never lost or applied twice.
// - Reconnect: exponential backoff + jitter; JOIN with last_known_sequence returns the ops we
//   missed. If one of them is our own in-flight op (ACK was lost), it counts as the ACK.
// - Offline editing: keep typing while disconnected; everything is rebased and sent on reconnect.
// - Ownership: REDIRECT / OWNER_CHANGED -> reconnect to the document's current owner server.
// - Presence: remote cursors are shifted through every op so they stay on the right character.
import { EventEmitter } from 'node:events';
import { randomUUID } from 'node:crypto';
import WebSocket from 'ws';
import { OtClient } from '../src/ot/otClient.js';
import { TextOperation, transformIndex } from '../src/ot/textOperation.js';

export function backoffDelay(attempt, random = Math.random) {
  const exp = Math.min(10_000, 200 * 2 ** attempt);
  return Math.round(exp / 2 + random() * (exp / 2));
}

export class DocClient extends EventEmitter {
  constructor({ apiUrl, apiUrls, token, documentId, name, ackTimeoutMs = 3000 }) {
    super();
    Object.assign(this, { token, documentId, name, ackTimeoutMs });
    this.apiUrls = apiUrls ?? [apiUrl]; // several = a load balancer: survive one server dying
    this.offline = false;
    this.dropNextAck = false; // test hook: simulate an ACK lost on the network
    this.clientId = randomUUID();
    this.text = '';
    this.ot = null;
    this.role = null;
    this.ws = null;
    this.endpoint = null;
    this.attempt = 0;
    this.closedByUser = false;
    this.inflightId = null;     // operation_id of the logical op currently in flight
    this.inflightMsg = null;    // exact message last transmitted for it
    this.inflightSocket = null; // socket it was transmitted on
    this.ackTimer = null;
    this.cursor = 0;
    this.remoteCursors = new Map(); // client_id -> {user_id, name, color, cursor}
    this.stats = { sent: 0, resent: 0, duplicateAcks: 0, remoteApplied: 0, reconnects: 0, redirects: 0 };
  }

  get revision() {
    return this.ot?.revision ?? null;
  }

  get pending() {
    return this.ot ? (this.ot.inflight ? 1 : 0) + (this.ot.buffer ? 1 : 0) : 0;
  }

  get connected() {
    return this.ws?.readyState === WebSocket.OPEN && this.joined;
  }

  async resolveEndpoint() {
    let lastErr;
    for (const api of this.apiUrls) {
      try {
        const res = await fetch(`${api}/documents/${this.documentId}`, { headers: { authorization: `Bearer ${this.token}` }, signal: AbortSignal.timeout(2000) });
        if (!res.ok) throw new Error(`open document failed: ${res.status}`);
        const meta = await res.json();
        this.role = meta.permission;
        return meta.collaboration_endpoint;
      } catch (err) {
        lastErr = err;
      }
    }
    throw lastErr;
  }

  /** Open the document; resolves once joined. */
  async open({ endpoint } = {}) {
    this.closedByUser = false;
    const resolved = await this.resolveEndpoint();
    this.endpoint = endpoint ?? resolved; // `endpoint` forces a server (to demo REDIRECT)
    await new Promise((resolve, reject) => {
      this.once('joined', resolve);
      this.once('fatal', reject);
      this.connect();
    });
    return this;
  }

  connect() {
    this.joined = false;
    const ws = new WebSocket(`${this.endpoint}?token=${encodeURIComponent(this.token)}`);
    this.ws = ws;
    ws.on('open', () => {
      ws.send(JSON.stringify({
        type: 'JOIN_DOCUMENT', document_id: this.documentId, client_id: this.clientId,
        last_known_sequence: this.ot ? this.ot.revision : undefined,
      }));
    });
    ws.on('message', (data) => {
      try {
        this.onMessage(JSON.parse(data));
      } catch (err) {
        this.emit('client_error', err);
      }
    });
    ws.on('close', (code) => this.onClose(ws, code));
    ws.on('error', () => {}); // 'close' follows
  }

  onClose(ws, code) {
    if (ws !== this.ws) return;
    this.joined = false;
    clearTimeout(this.ackTimer);
    this.emit('disconnected', code);
    if (this.closedByUser || this.offline) return;
    if (code === 4003) {
      this.emit('fatal', new Error('access revoked'));
      return;
    }
    this.stats.reconnects++;
    const delay = code === 4002 ? 0 : backoffDelay(this.attempt++);
    setTimeout(async () => {
      if (this.closedByUser) return;
      try {
        // 4002: we were told exactly where to go. Otherwise ask the API who owns the document now.
        if (code !== 4002) this.endpoint = await this.resolveEndpoint();
      } catch { /* API down too: retry with the old endpoint */ }
      this.connect();
    }, delay);
  }

  close() {
    this.closedByUser = true;
    clearTimeout(this.ackTimer);
    this.ws?.close(1000);
  }

  /** Simulate a network drop (no clean close frame); reconnects automatically. */
  dropConnection() {
    this.ws?.terminate();
  }

  /** Simulate being offline for a while (keep editing locally). */
  goOffline() {
    this.offline = true;
    this.ws?.terminate();
  }

  goOnline() {
    this.offline = false;
    return new Promise((resolve) => {
      this.once('joined', resolve);
      this.connect();
    });
  }

  // ------------------------------------------------------------------ OtClient hooks

  hooks() {
    return {
      send: (op, baseVersion) => {
        if (!this.inflightId) this.inflightId = randomUUID(); // new logical op; resends keep the id
        this.inflightMsg = { type: 'OPERATION', document_id: this.documentId, operation_id: this.inflightId, base_version: baseVersion, operation: op.toJSON() };
        this.transmit();
      },
      applyRemote: (op) => this.applyToText(op, true),
    };
  }

  transmit(isResend = false) {
    clearTimeout(this.ackTimer);
    if (!this.inflightMsg) return;
    if (this.ws?.readyState === WebSocket.OPEN && this.joined) {
      this.ws.send(JSON.stringify(this.inflightMsg));
      this.inflightSocket = this.ws;
      this.stats[isResend ? 'resent' : 'sent']++;
    }
    // No ACK in time -> resend the identical message (same operation_id, same base_version).
    this.ackTimer = setTimeout(() => this.transmit(true), this.ackTimeoutMs);
  }

  applyToText(op, remote) {
    this.text = op.apply(this.text);
    if (remote) this.cursor = transformIndex(this.cursor, op);
    for (const c of this.remoteCursors.values()) if (c.cursor != null) c.cursor = transformIndex(c.cursor, op);
    if (remote) {
      this.stats.remoteApplied++;
      this.emit('change', { remote: true, op });
    }
  }

  /** A server op at `seq`: either the ACK of our own in-flight op, or someone else's edit. */
  serverOp(seq, operationId, opJson) {
    if (seq <= this.ot.revision) return; // already have it
    if (seq !== this.ot.revision + 1) {
      this.ws.send(JSON.stringify({ type: 'SYNC_REQUEST', document_id: this.documentId, last_known_sequence: this.ot.revision }));
      return;
    }
    if (operationId && operationId === this.inflightId) return this.ackInflight(seq);
    this.ot.applyServer(TextOperation.fromJSON(opJson), seq);
    return undefined;
  }

  ackInflight(seq) {
    clearTimeout(this.ackTimer);
    this.inflightId = null;
    this.inflightMsg = null;
    this.ot.ack(seq); // may immediately send the buffered ops as the next in-flight op
    if (!this.ot.inflight) this.emit('synced', seq);
  }

  // ------------------------------------------------------------------ protocol

  onMessage(m) {
    switch (m.type) {
      case 'JOINED': {
        this.joined = true;
        this.attempt = 0;
        this.role = m.role;
        this.color = m.color;
        if (!this.ot) {
          this.text = m.content ?? '';
          this.ot = new OtClient(m.current_sequence, this.hooks());
        } else if (m.mode === 'operations') {
          for (const o of m.operations) this.serverOp(o.server_sequence, o.operation_id, o.operation);
        } else {
          // Snapshot on a rejoin: only safe if nothing local is pending.
          if (this.pending) throw new Error('cannot rebase pending edits onto a snapshot');
          this.text = m.content;
          this.ot.revision = m.current_sequence;
        }
        // Our in-flight op was not in the missed ops -> the server never got it: resend (rebased).
        if (this.inflightId && this.inflightSocket !== this.ws) {
          this.inflightMsg = { ...this.inflightMsg, base_version: this.ot.revision, operation: this.ot.inflight.toJSON() };
          this.transmit(true);
        }
        this.remoteCursors.clear();
        for (const p of m.presence ?? []) this.remoteCursors.set(p.client_id, p);
        this.emit('joined', m);
        break;
      }
      case 'OPERATION_ACCEPTED':
        if (this.dropNextAck && m.operation_id === this.inflightId) {
          this.dropNextAck = false;
          this.ws.terminate(); // ACK "lost": we never saw it, connection drops
          break;
        }
        if (m.duplicate) this.stats.duplicateAcks++;
        if (m.operation_id === this.inflightId) this.ackInflight(m.server_sequence);
        break;
      case 'REMOTE_OPERATION':
        this.serverOp(m.server_sequence, m.operation_id, m.operation);
        this.emit('remote', m);
        break;
      case 'SYNC_RESPONSE':
        for (const o of m.operations) this.serverOp(o.server_sequence, o.operation_id, o.operation);
        break;
      case 'PRESENCE_BROADCAST':
        if (m.status === 'LEFT') this.remoteCursors.delete(m.client_id);
        else this.remoteCursors.set(m.client_id, m);
        this.emit('presence', m);
        break;
      case 'REDIRECT':
        this.stats.redirects++;
        this.endpoint = m.endpoint; // server closes with 4002 next; we reconnect there
        this.emit('redirect', m);
        break;
      case 'ROLE_CHANGED':
        this.role = m.role;
        this.emit('role', m.role);
        break;
      case 'ERROR':
        if (m.retryable && m.operation_id && m.operation_id === this.inflightId) {
          clearTimeout(this.ackTimer);
          this.ackTimer = setTimeout(() => this.transmit(true), 300);
        }
        this.emit('server_error', m);
        break;
      default:
        this.emit(m.type, m);
    }
  }

  // ------------------------------------------------------------------ editing API

  assertEditable() {
    if (!['OWNER', 'EDITOR'].includes(this.role)) throw new Error(`read-only (${this.role})`);
    if (!this.ot) throw new Error('document not open');
  }

  edit(op) {
    this.assertEditable();
    this.applyToText(op, false);
    this.ot.applyLocal(op); // works offline too: buffered and sent after reconnect
    this.emit('change', { remote: false, op });
    return op;
  }

  insert(position, str) {
    const op = TextOperation.insertAt(this.text.length, position, str);
    if (this.cursor >= position) this.cursor += str.length;
    return this.edit(op);
  }

  delete(position, count) {
    const op = TextOperation.deleteAt(this.text.length, position, count);
    if (this.cursor > position) this.cursor = Math.max(position, this.cursor - count);
    return this.edit(op);
  }

  setCursor(position, selection) {
    this.cursor = position;
    if (this.connected) this.ws.send(JSON.stringify({ type: 'PRESENCE_UPDATE', document_id: this.documentId, cursor: position, selection }));
  }

  /** Resolves when nothing is pending (all local edits acknowledged). */
  waitSynced(timeoutMs = 10_000) {
    return new Promise((resolve, reject) => {
      const t0 = Date.now();
      const tick = () => {
        if (!this.pending && this.connected) return resolve();
        if (Date.now() - t0 > timeoutMs) return reject(new Error(`still ${this.pending} pending after ${timeoutMs}ms`));
        setTimeout(tick, 20);
      };
      tick();
    });
  }
}
