// Local storage engine of one node: an in-memory map backed by an append-only log.
//
//   write  -> merge into memory -> append one JSON line to the log -> ack
//   start  -> replay the log (last line per key wins) -> rewrite it compacted
//
// Appending is the fastest way to write durably: no seeks, no in-place updates. The log grows
// with every write, so it is compacted (rewritten with only the latest state) on startup.
// Real engines (Bitcask, LSM trees in Cassandra/RocksDB) do the same thing continuously, in the background.
//
// Hints (data held for a dead node, see hinted handoff) live in a second log.
import { appendFile, mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { reconcile } from '../shared/vclock.js';

export class Storage {
  constructor(dir, nodeId) {
    this.dataFile = `${dir}/${nodeId}.log`;
    this.hintFile = `${dir}/${nodeId}.hints.log`;
    this.dir = dir;
    this.nodeId = nodeId;
    this.data = new Map();  // key -> versions[]
    this.hints = new Map(); // `${target}\u0000${key}` -> { target, key, versions }
    this.counter = 0;       // this node's vector-clock counter; never reused, even after a restart
  }

  async open() {
    await mkdir(this.dir, { recursive: true });
    for (const line of await readLines(this.dataFile)) {
      const { key, versions } = JSON.parse(line);
      if (versions.length) this.data.set(key, versions); else this.data.delete(key);
    }
    for (const line of await readLines(this.hintFile)) {
      const h = JSON.parse(line);
      const id = `${h.target}\u0000${h.key}`;
      if (h.delivered) this.hints.delete(id); else this.hints.set(id, h);
    }
    // Resume this node's counter after the highest value it ever issued (data AND hints).
    const all = [...this.data.values(), ...[...this.hints.values()].map((h) => h.versions)].flat();
    for (const v of all) this.counter = Math.max(this.counter, v.vc[this.nodeId] ?? 0);
    // A coordinator also stamps keys it does NOT store, so its log can't hold every value it
    // issued. Reusing one would make two different writes look identical (equal clocks).
    // Starting from the wall clock in ms guarantees a restarted node never goes backwards.
    this.counter = Math.max(this.counter, Date.now());
    // Compaction: rewrite each log with only the live state.
    await rewrite(this.dataFile, [...this.data].map(([key, versions]) => ({ key, versions })));
    await rewrite(this.hintFile, [...this.hints.values()]);
    return { keys: this.data.size, hints: this.hints.size };
  }

  nextCounter() {
    return ++this.counter;
  }

  get(key) {
    return this.data.get(key) ?? [];
  }

  /** Merge incoming versions with what we have; persist only if something changed. */
  async put(key, incoming) {
    const before = this.get(key);
    const merged = reconcile([...before, ...incoming]);
    if (JSON.stringify(merged) === JSON.stringify(before)) return merged;
    this.data.set(key, merged);
    await appendFile(this.dataFile, `${JSON.stringify({ key, versions: merged })}\n`);
    return merged;
  }

  /** Simulates losing a replica's copy (disk failure, bug) so read repair can be shown. */
  async forget(key) {
    this.data.delete(key);
    await appendFile(this.dataFile, `${JSON.stringify({ key, versions: [] })}\n`);
  }

  async addHint(target, key, versions) {
    const id = `${target}\u0000${key}`;
    const prev = this.hints.get(id)?.versions ?? [];
    const h = { target, key, versions: reconcile([...prev, ...versions]) };
    this.hints.set(id, h);
    await appendFile(this.hintFile, `${JSON.stringify(h)}\n`);
  }

  async removeHint(target, key) {
    this.hints.delete(`${target}\u0000${key}`);
    await appendFile(this.hintFile, `${JSON.stringify({ target, key, delivered: true })}\n`);
  }

  /** Versions this node can serve for a key: its own replica plus any hints it holds. */
  readable(key) {
    const hinted = [...this.hints.values()].filter((h) => h.key === key).flatMap((h) => h.versions);
    return reconcile([...this.get(key), ...hinted]);
  }
}

async function readLines(file) {
  try {
    return (await readFile(file, 'utf8')).split('\n').filter(Boolean);
  } catch (err) {
    if (err.code === 'ENOENT') return [];
    throw err;
  }
}

async function rewrite(file, records) {
  const tmp = `${file}.tmp`;
  await writeFile(tmp, records.map((r) => `${JSON.stringify(r)}\n`).join(''));
  await rename(tmp, file); // atomic: a crash mid-compaction leaves the old log intact
}
