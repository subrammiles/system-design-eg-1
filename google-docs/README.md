# Collaborative Document Editor (Google Docs-style)

Runnable implementation of the Google Docs system design: many users edit the same document at
once, everyone converges to the same text, and nobody's change is lost.

**Approach:** Operational Transformation (OT) with one authoritative sequencer per document.
The design compares OT and CRDT and picks OT for centralized collaboration. Clients **send
operations, not documents**.

**Stack:**
- Node.js collaboration servers: REST for the document service, plus WebSocket for live editing;
- PostgreSQL for metadata, ACL, the durable operation log, snapshots and versions;
- Redis for document-ownership leases, the server registry, ACL change events and notifications.

## Architecture

```
 Browser (optimistic UI: confirmed state + pending ops)        REST: create / share / versions / restore
   │  WebSocket: JOIN, OPERATION{operation_id, base_version}, PRESENCE
   ▼
 collab-1 ◄──── REDIRECT ────► collab-2          (any server; exactly ONE owns a given document)
   │ owner of doc X
   │   DocumentSession (in memory): text, version, recent ops, editors, cursors
   │   per op:  authorize → dedupe operation_id → OT-rebase from base_version
   │            → persist as next sequence (FENCED by owner_epoch) → ACK → broadcast
   ▼
 PostgreSQL: documents(current_sequence, owner_epoch) · document_operations(seq, operation_id UNIQUE)
             document_snapshots(every N ops) · document_versions · document_permissions
 Redis:      doc:owner:{id} lease (renewed every 3 s) · collab:server:{id} endpoints · 'acl' pub/sub
```

| Design component | Code |
|---|---|
| OT engine (apply / compose / transform / cursor transform) | [src/ot/textOperation.js](src/ot/textOperation.js) |
| Authoritative document (rebase on base_version, sequence) | [src/ot/otServer.js](src/ot/otServer.js) |
| Client state machine (optimistic UI, pending buffer, rebasing) | [src/ot/otClient.js](src/ot/otClient.js) |
| Collaboration session (operation pipeline, presence, snapshots) | [src/server/documentSession.js](src/server/documentSession.js) |
| Ownership, failover, epoch fencing | [src/server/ownership.js](src/server/ownership.js), `persistOperation` in [src/server/repo.js](src/server/repo.js) |
| Document / permission / version services + WebSocket protocol | [src/server/server.js](src/server/server.js) |
| Client (ACK + retry, reconnect + sync, offline, redirects, cursors) | [client/docClient.js](client/docClient.js) |
| Schema | [scripts/schema.sql](scripts/schema.sql) |

## Key design decisions

### 1. OT that is proven, not hoped
An operation covers the whole document as `retain(n)` / `insert(str)` / `delete(n)`
components. For example, `[6, "Beautiful ", 5]` is `INSERT(6,"Beautiful ")` on "Hello World".
Since every op knows the document length it expects, a stale or malformed op is rejected
instead of corrupting text.
- **`transform(a, b)`** satisfies `apply(apply(S,a), b′) = apply(apply(S,b), a′)`. **3,000 random pairs** are checked in the tests.
- **Ties:** the earlier-accepted op wins, so both of the doc's examples come out exactly as written:
  - concurrent `INSERT(0,"A")` + `INSERT(0,"B")` gives **ABHello**, with B transformed to `INSERT(1,"B")`;
  - `INSERT(0,"A")` + `DELETE(0,1)` gives **Aello**, with the delete transformed to `DELETE(1,1)`, so Bob still deletes the H.
- **Overlapping deletes** remove the shared text only once.
- **Whole-system simulation:** the tests run 200 sessions of 4 editors using the real client state machine, with FIFO channels and random interleaving. Every client always converges to the server's text.

### 2. Three identifiers, three jobs
| Field | Set by | Purpose |
|---|---|---|
| `operation_id` | client | Idempotency: a retry gets the original ACK. Enforced in memory and by `UNIQUE(document_id, operation_id)` |
| `base_version` | client | Which document state the op was written against, so the server knows which ops to transform it past |
| `server_sequence` | owner | The authoritative order. `PRIMARY KEY(document_id, sequence)` and gap-free |

### 3. One owner per document, made safe with fencing
Ordering needs a single sequencer per document.
- **Who owns:** a Redis lease (`SET NX PX 10s`, renewed every 3 s). Clients that reach a different server get `REDIRECT` to the owner.
- **The epoch:** taking ownership also bumps `documents.owner_epoch` in PostgreSQL, and that becomes the server's **fencing token**. Every write is `UPDATE documents SET current_sequence = n WHERE owner_epoch = $mine AND current_sequence = n−1`.
- **Zombies can't write:** a server that was paused or partitioned, and still believes it owns the document, has its writes rejected by the database itself. It abandons the session, and its clients reconnect to the real owner.
- **Failover:** if the owner crashes, its lease expires, the next server to see a JOIN takes ownership with epoch+1, and it rebuilds the document from **snapshot + tail**.
- **Durability:** the ACK is sent only after the op is persisted, so acknowledged edits survive crashes.

### 4. Client: optimistic UI, pending buffer, rebasing
- **Local edits show instantly.** At most **one op is in flight**. Later keystrokes are `compose`d into a buffer, so 450 keystrokes in the demo became about 50 sequenced ops.
- **Remote ops** are transformed past the in-flight op and the buffer, and those are rebased in turn, so the user's intent and cursor stay put.
- **ACK + retry:** an unacknowledged op is resent with the **same operation_id**.
- **Lost ACK:** on reconnect, `JOIN{last_known_sequence}` returns the missed ops. If one of them is the client's own in-flight `operation_id`, that counts as the ACK, so it isn't applied twice.
- **Offline:** keep typing with no connection. On reconnect the client fetches the missed ops, rebases its buffer and sends it.
- **Reconnect** uses exponential backoff with jitter, across several API URLs (as a load balancer would).

### 5. Snapshots, cold documents, history
- **Snapshots:** every N ops (`SNAPSHOT_EVERY`). Loading a document is the latest snapshot plus the ops after it, never a replay from zero.
- **Cold documents:** a document with no editors is unloaded after `SESSION_IDLE_MS`, after a final snapshot and releasing the lease. Only hot documents live in memory.
- **Version history:** named checkpoints at a sequence. Viewing a version rebuilds it with snapshot + replay.
- **Restore** is a new edit, sequenced by the owner and broadcast to everyone editing. Later history is **not erased**. A restore sent to a non-owner server is answered with 307 to the owner.

### 6. Permissions and presence
- **Permissions:** OWNER / EDITOR / COMMENTER / VIEWER, stored in PostgreSQL.
  - **Every op** is authorized on the server: a viewer's hand-crafted op gets `READ_ONLY`.
  - **Revoking** publishes an ACL event, and the owner closes that user's live socket immediately.
- **Presence** (cursors, selections, join/leave) is broadcast but **never persisted**. Remote cursors are shifted through every op with `transformIndex`, so they stay on the right character.

## Data model
| Table | Notes |
|---|---|
| `documents` | `current_sequence` (latest accepted op), `owner_epoch` (fencing token), `owner_server`, `status` |
| `document_permissions` | `PRIMARY KEY (document_id, user_id)`, role |
| `document_operations` | `PRIMARY KEY (document_id, sequence)`, `UNIQUE (document_id, operation_id)`, base_version, the **transformed** op as applied, owner_epoch |
| `document_snapshots` | full text at a sequence |
| `document_versions` | named checkpoints (sequence) |

## Run it

```bash
docker compose up -d --build       # postgres, redis, two collaboration servers (8091, 8092)
# Port clash? PG_HOST_PORT=5435 REDIS_HOST_PORT=6394 docker compose up -d --build

npm install
npm test                           # 9 OT tests incl. 3,000-pair TP1 property + 200 simulated sessions
DATABASE_URL=postgres://docs:docs@localhost:5432/docs npm run demo   # end-to-end (kills a server!)
```

### What the demo verifies (all passing, repeatable)
| Scenario | Result |
|---|---|
| Client connects to the non-owner server | `REDIRECT`, then it rejoins the owner |
| Insert "Beautiful " | Only `INSERT(6,"Beautiful ")` travels and is logged |
| Doc example 1 (both insert at 0) | Both clients converge to **ABHello** |
| Doc example 2 (insert vs delete at 0) | **Aello** on both |
| 3 editors × 150 random keystrokes at once | Identical text on all clients and the server |
| Same `operation_id` sent twice | Second gets `duplicate: true` with the same sequence. Applied once |
| ACK lost, then reconnect | Own op found among the missed ops, counted as the ACK, not re-applied |
| Viewer | Sees live edits. Client refuses to edit. A raw op gets `READ_ONLY` |
| Presence | Alice's cursor 5 becomes 8 after Bob types 3 characters before it, on both screens |
| Offline editing | Bob's 2 offline edits plus Alice's concurrent edit all survive the reconnect |
| Versions | "Draft 1" rebuilt from `snapshot@50 + 3 ops`. Restore via the non-owner gives a 307 and a new revision, broadcast to all |
| Revoke | The live editor gets `ACCESS_REVOKED` and is disconnected |
| Snapshots | The non-owner rebuilds the text from snapshot + tail, and it matches the live text |
| **Fencing** | Epoch bumped behind the owner's back: its write is rejected by the DB fence, it abandons the session, clients rejoin, and the op is applied once |
| **Failover** | `docker compose kill` of the owner. The lease expires, the other server takes over at epoch+1, edits typed during the outage are kept, and the log is gap-free |

**Bug found while testing:** restore sent to the non-owner returned 401. `fetch` follows a 307
automatically, but it strips `Authorization` on cross-origin redirects (8092 → 8091). The client
now follows 307s itself.

## Scaling notes
- **Gateways vs owners:** connections can terminate anywhere. Production would route by document id at an L7 load balancer, so redirects become rare.
- **Ownership is per document**, so documents spread across servers. One server holds thousands of hot documents in memory, and cold documents cost nothing.
- **Hot documents:** throughput per document is bounded by one sequencer plus one database write per op. Batching (client compose, already done) keeps that far above human typing speed. Group commit of several ops per transaction is the next step.
- **Storage:** move the operation log to Cassandra (`(document_id, sequence)` partitioning) and big snapshots to object storage. Compact old ops beyond the version-history retention.

## Not implemented / simplifications
- **Plain text only.** Rich text and blocks (paragraphs, tables, images) would need block-level ops and attributes. The doc discusses this as a content-model extension.
- **No CRDT variant, comments, search indexing or media.**
- **JSON over WebSocket** instead of Protobuf/MessagePack.
- **Positions are JavaScript string indices** (UTF-16 code units).
- **Auth** is an HMAC token. There's no load balancer in front: clients get both server URLs.
