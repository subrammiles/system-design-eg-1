// Document ownership: exactly one collaboration server sequences a document at a time.
//
//   doc:owner:{doc}        STRING server id, with a lease TTL; the owner renews it every few seconds
//   collab:server:{id}     HASH   {ws, http} public endpoints, heartbeat TTL
//
// The Redis lease decides WHO should own a document (cheap, fast failover). It is not, on its
// own, enough for safety: a paused or partitioned old owner may still believe it owns the
// document. So acquiring also bumps documents.owner_epoch in PostgreSQL, and every write is
// fenced by that epoch (see Repo.persistOperation). Writes from an old owner are rejected.

const RENEW_LUA = `
  if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
  return 0`;
const RELEASE_LUA = `
  if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
  return 0`;

export class Ownership {
  constructor({ redis, repo, serverId, leaseMs, publicWsUrl, publicHttpUrl }) {
    Object.assign(this, { redis, repo, serverId, leaseMs, publicWsUrl, publicHttpUrl });
    if (!redis.ownerRenew) redis.defineCommand('ownerRenew', { numberOfKeys: 1, lua: RENEW_LUA });
    if (!redis.ownerRelease) redis.defineCommand('ownerRelease', { numberOfKeys: 1, lua: RELEASE_LUA });
  }

  key(documentId) {
    return `doc:owner:${documentId}`;
  }

  async heartbeat() {
    await this.redis.multi()
      .hset(`collab:server:${this.serverId}`, 'ws', this.publicWsUrl, 'http', this.publicHttpUrl)
      .pexpire(`collab:server:${this.serverId}`, this.leaseMs * 2)
      .exec();
  }

  async endpointsOf(serverId) {
    const e = await this.redis.hgetall(`collab:server:${serverId}`);
    return e?.ws ? { server_id: serverId, ws: e.ws, http: e.http } : null;
  }

  /** Who owns this document right now (null if nobody: any server may take it). */
  async owner(documentId) {
    const serverId = await this.redis.get(this.key(documentId));
    return serverId ? this.endpointsOf(serverId) : null;
  }

  /**
   * @returns {Promise<{owned: true, epoch: number} | {owned: false, owner: object|null}>}
   */
  async acquire(documentId) {
    const ok = await this.redis.set(this.key(documentId), this.serverId, 'PX', this.leaseMs, 'NX');
    if (!ok) {
      const current = await this.redis.get(this.key(documentId));
      if (current === this.serverId) return { owned: true, epoch: null }; // already ours
      return { owned: false, owner: current ? await this.endpointsOf(current) : null };
    }
    const taken = await this.repo.takeOwnership(documentId, this.serverId);
    if (!taken) {
      await this.release(documentId);
      return { owned: false, owner: null, missing: true };
    }
    return { owned: true, epoch: taken.owner_epoch };
  }

  async renew(documentId) {
    return (await this.redis.ownerRenew(this.key(documentId), this.serverId, this.leaseMs)) === 1;
  }

  async release(documentId) {
    await this.redis.ownerRelease(this.key(documentId), this.serverId);
  }
}
