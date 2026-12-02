// WebSocket manager: which WebSocket handler holds which user's socket.
//
//   ws:user:{id}     gateway id (TTL, refreshed by heartbeats)   user  -> handler
//   ws:gw:{gw}       set of user ids                              handler -> users (reverse map)
//   gw:{gw}          pub/sub channel the handler listens on
//
// Any service can push to a user without knowing where they're connected.
export async function pushToUser(redis, userId, message) {
  const gw = await redis.get(`ws:user:${userId}`);
  if (!gw) return false; // offline: the app catches up via REST when it reconnects (push notification in prod)
  await redis.publish(`gw:${gw}`, JSON.stringify({ user_id: userId, message }));
  return true;
}
