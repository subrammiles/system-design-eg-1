# Distributed Key-Value Store (Dynamo-style)

Runnable implementation of the "design a key-value store" problem: `put(key, value)` and
`get(key)` on a cluster of machines that stays available while nodes fail. The design follows
Amazon's Dynamo paper, which Cassandra, Riak and DynamoDB build on.

- **Stack:** Node.js 22 + Express. No database: **each node is the database**
- **Scale target:** billions of keys, values < 1 MB, 100K+ ops/s, always writable (AP in CAP terms)

## Architecture

```
            client: PUT /kv/cart:42  (to ANY node; that node becomes the coordinator)
                                │
        ┌───────────────────────▼────────────────────────┐
        │            consistent-hash ring                 │
        │   node-1 ── node-2 ── node-3 ── node-4 ── node-5│   100 virtual nodes each
        └────────────────────────────────────────────────┘
   hash("cart:42") → walk clockwise → preference list [node-2, node-4, node-1]   (N = 3)
                                │
     coordinator sends to all 3 replicas, answers the client after W = 2 acks
     node down? → next healthy node stores a HINT and hands it back later

   each node:  in-memory map + append-only log (/data)   heartbeats to all peers every 500 ms
```

| Design component | Code |
|---|---|
| Consistent hashing, virtual nodes, sloppy-quorum targets | [src/shared/ring.js](src/shared/ring.js) |
| Vector clocks, conflict detection, siblings | [src/shared/vclock.js](src/shared/vclock.js) |
| Storage engine: append-only log, replay, compaction, hints | [src/node/storage.js](src/node/storage.js) |
| Coordinator: quorums, read repair, hinted handoff, failure detection | [src/node/server.js](src/node/server.js) |

## Key design decisions

**Partitioning: consistent hashing with virtual nodes.** `hash(key) % nodeCount` would move ~5/6
of all keys when a 6th node joins. On a ring, only the keys between the new node's positions and
their predecessors move (~1/6). The unit tests measure both. With one position per node, load is
uneven and a dead node's load all lands on one neighbour. With 100 virtual nodes each, load is even
(the demo shows the spread) and a failure is absorbed by everyone.

**Replication: N = 3, tunable quorums R and W.** Every write goes to the key's 3 replicas. The
client gets an answer after W acks, and a read after R replies. With **R + W > N** (2 + 2 > 3),
every read overlaps the latest write on at least one replica. The quorum can be chosen per request
(`?w=1` fast and less safe, `?r=3` slow and fresh). The demo shows `w=3` failing with 3 of 5 nodes down while `w=2` succeeds.

**Availability first: sloppy quorum + hinted handoff.** If a replica is down, the next healthy
node on the ring takes the write and keeps it as a **hint** for the dead node. When that node
returns, the hint is delivered and deleted. Writes never fail just because one replica is down.

**Conflicts: vector clocks, not last-write-wins.** Every value carries a vector clock
`{node: counter}`. A client reads (getting a `context`), then writes with that context. If two
clients write from the same context through different nodes, neither clock dominates the other:
the store keeps **both as siblings** and returns them on the next read. The client merges them
(e.g. union of two shopping carts) and writes back. With LWW one write would silently disappear,
and wall clocks drift between machines anyway.

**Self-healing.** Three mechanisms, for three kinds of divergence:

| Mechanism | Fixes | When |
|---|---|---|
| Hinted handoff | Writes missed while a node was down | When the node returns |
| Read repair | Any stale/missing replica of a key **that gets read** | In the background, after the read |
| Anti-entropy (Merkle trees) | Cold keys that are never read | Continuously. *Not implemented here*, see below |

**Failure detection.** Every node pings every other node every 500 ms; silent for 1.5 s = down.
Nodes may briefly disagree about who is alive. That's fine: membership views only need to
converge, and the quorum and hint logic tolerates disagreement.

**Storage: an append-only log.** Each write is one appended line (no seeks, no in-place
updates), acknowledged after the append. On startup the log is replayed, then **compacted**
(rewritten with only the latest state, via a temp file + atomic rename). Real engines use an
LSM tree: an in-memory memtable, flushed to sorted files (SSTables), merged in the background.

**Deletes are tombstones.** A delete is a write of a "deleted" marker, so it replicates, is
ordered by vector clocks, and is repaired like any write. Simply removing the key would let a
stale replica "resurrect" it via read repair.

## Run it

```bash
docker compose up -d --build     # 5 nodes on :7001-:7005, each with its own data volume
npm install && npm test          # ring balance & key movement, vector clocks, log replay & compaction
npm run demo                     # end-to-end, every step asserts (~1.5 min; stops/kills/restarts nodes)
docker compose down -v
```

Try it by hand:
```bash
curl -X PUT localhost:7001/kv/greeting -H 'content-type: application/json' -d '{"value":"hello"}'
curl localhost:7004/kv/greeting                 # read through another node
curl localhost:7002/ring/greeting               # which 3 nodes own it
docker compose stop node-2; sleep 2
curl localhost:7001/cluster                     # node-2 marked down; hintsHeld appears after a write
```

## Bugs found while building it

- **Vector-clock counter reused after a restart.** A node rebuilt its counter from the clocks in
  its own log. A coordinator also stamps keys it doesn't store, though, so after a restart it
  could issue a counter value again. Two different writes then had *equal* clocks and one was
  dropped as a duplicate. Fix: the counter starts from the wall clock (ms) at startup, so it never
  goes backwards ([storage.js](src/node/storage.js)).
- **A write racing the failure detector lost its hint.** A node crashed, and a write arrived
  before the heartbeats noticed (up to 1.5 s). The coordinator still sent the write to the dead
  node, the other two replicas made the W=2 quorum, and the client got 200. But nobody kept a hint,
  so the dead node stayed stale after restarting. Fix: a failed replica write is retried on the
  next spare node **as a hint** ([server.js](src/node/server.js) `coordinatePut`). The demo kills a
  node and writes immediately to prove it.

## Scaling notes

- **Adding a node** = adding its tokens to the ring and streaming the affected key ranges from
  their current owners. Here the membership list is static (env `PEERS`). Real systems gossip membership changes.
- **Gossip instead of all-to-all heartbeats:** pinging every peer is O(n²) messages. Gossip
  (each node talks to a few random peers per second) scales to thousands of nodes.
- **Hot keys** still land on 3 nodes. Mitigations: caching in front, or splitting the key (`key#0..k`).
- **Multi-datacenter:** replicate to N nodes per DC, and use quorums local to the DC (Cassandra's `LOCAL_QUORUM`).

## Not implemented / simplifications

- **Anti-entropy with Merkle trees.** Replicas compare hash trees of their key ranges and sync
  only the differing branches. Without it, a key that is never read again can stay inconsistent
  after a lost hint.
- **No membership changes at runtime** (no rebalancing), and **no fsync per write**. The append
  survives a process crash, but not a power loss. Real stores batch fsyncs (group commit).
- **Sibling explosion** is not bounded, and vector clocks are not pruned. Riak uses dotted version vectors.
- **Values are kept in memory.** The log is only for recovery, so the dataset must fit in RAM.
