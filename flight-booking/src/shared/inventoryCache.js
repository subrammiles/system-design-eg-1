// Redis side of inventory. Fast, shared across servers - but NEVER the source of truth.
//
//   lock:seat:{flight}:{seat}   distributed seat lock = booking id, TTL (SET NX PX). Acquired for
//                               ALL seats of a booking atomically (Lua), so two people grabbing
//                               overlapping seats can't deadlock or half-succeed.
//   seatmap:{flight}            bitmap, 1 bit per seat (ordinal): 1 = held/booked. O(1) checks;
//                               a 180-seat plane is 23 bytes. Rebuilt from the DB if missing.
//   avail:{flight}:{cabin}      "virtual inventory" for search: seats left (eventually consistent)
//   queue:{flight}:*            flash-sale waiting room (tail = tickets issued, head = admitted)
//
// The database row (status + version) is the final arbiter: Redis can lose data or be stale.

const LOCK_ALL = `
  for i = 1, #KEYS do
    local v = redis.call('GET', KEYS[i])
    if v and v ~= ARGV[1] then return i end
  end
  for i = 1, #KEYS do redis.call('SET', KEYS[i], ARGV[1], 'PX', ARGV[2]) end
  return 0`;
const UNLOCK_ALL = `
  local n = 0
  for i = 1, #KEYS do
    if redis.call('GET', KEYS[i]) == ARGV[1] then redis.call('DEL', KEYS[i]); n = n + 1 end
  end
  return n`;

export class InventoryCache {
  constructor(redis) {
    this.redis = redis;
    if (!redis.seatLockAll) redis.defineCommand('seatLockAll', { lua: LOCK_ALL });
    if (!redis.seatUnlockAll) redis.defineCommand('seatUnlockAll', { lua: UNLOCK_ALL });
  }

  lockKeys(flightId, seats) {
    return [...seats].sort().map((s) => `lock:seat:${flightId}:${s}`);
  }

  /** @returns {Promise<string|null>} null if all locked, else the seat held by someone else */
  async lockSeats(flightId, seats, owner, ttlMs) {
    const keys = this.lockKeys(flightId, seats);
    const r = await this.redis.seatLockAll(keys.length, ...keys, owner, ttlMs);
    return r === 0 ? null : keys[r - 1].split(':').pop();
  }

  unlockSeats(flightId, seats, owner) {
    if (!seats?.length) return 0;
    const keys = this.lockKeys(flightId, seats);
    return this.redis.seatUnlockAll(keys.length, ...keys, owner);
  }

  // ---- seat bitmap ----
  async ensureSeatMap(pool, flightId) {
    if (await this.redis.exists(`seatmap:${flightId}`)) return;
    const { rows } = await pool.query('SELECT ordinal, status FROM seats WHERE flight_id = $1', [flightId]);
    const bits = Buffer.alloc(Math.ceil((rows.length + 1) / 8) + 1); // +1 byte so the key always exists
    for (const r of rows) if (r.status !== 'AVAILABLE') bits[r.ordinal >> 3] |= 0x80 >> (r.ordinal & 7);
    await this.redis.set(`seatmap:${flightId}`, bits, 'NX');
  }

  async setSeatBits(flightId, ordinals, taken) {
    if (!ordinals.length || !(await this.redis.exists(`seatmap:${flightId}`))) return;
    const p = this.redis.pipeline();
    for (const o of ordinals) p.setbit(`seatmap:${flightId}`, o, taken ? 1 : 0);
    await p.exec();
  }

  async seatMapBits(flightId) {
    return this.redis.getBuffer(`seatmap:${flightId}`);
  }

  // ---- virtual inventory ----
  adjustAvailability(flightId, cabin, delta) {
    return this.redis.eval(
      "if redis.call('EXISTS', KEYS[1]) == 1 then return redis.call('INCRBY', KEYS[1], ARGV[1]) end return nil",
      1, `avail:${flightId}:${cabin}`, delta);
  }
}

export const bitIsSet = (buf, ordinal) => Boolean(buf && buf[ordinal >> 3] & (0x80 >> (ordinal & 7)));
