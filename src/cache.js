const { createClient } = require('redis');

const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';
const USERS_TTL_SEC = Number(process.env.CACHE_TTL_SEC || 30);

const client = createClient({ url: REDIS_URL });

client.on('error', (err) => {
  console.error('Redis error:', err.message);
});

function firstUserKey(instanceId) {
  return `cache:users:first:${instanceId}`;
}

async function initCache() {
  if (!client.isOpen) {
    await client.connect();
  }
  await client.ping();
}

async function healthCheck() {
  if (!client.isOpen) return false;
  const pong = await client.ping();
  return pong === 'PONG';
}

async function getCachedFirstUser(instanceId) {
  if (!client.isOpen) return null;
  const raw = await client.get(firstUserKey(instanceId));
  if (!raw) return null;
  return JSON.parse(raw);
}

async function setCachedFirstUser(instanceId, user) {
  if (!client.isOpen) return;
  const payload = {
    ...user,
    cachedBy: instanceId,
  };
  await client.set(firstUserKey(instanceId), JSON.stringify(payload), {
    EX: USERS_TTL_SEC,
  });
}

async function invalidateFirstUser() {
  if (!client.isOpen) return;
  const keys = await client.keys('cache:users:first:*');
  if (keys.length) {
    await client.del(keys);
  }
  await client.del('cache:users');
  await client.del('cache:users:first');
}

async function getStats() {
  if (!client.isOpen) {
    return { ok: false, keys: 0, ttlSec: USERS_TTL_SEC };
  }
  const keys = await client.keys('cache:*');
  const byInstance = {};
  for (const key of keys) {
    if (!key.startsWith('cache:users:first:')) continue;
    const instance = key.replace('cache:users:first:', '');
    const raw = await client.get(key);
    byInstance[instance] = raw ? JSON.parse(raw) : null;
  }
  return {
    ok: true,
    keys: keys.length,
    ttlSec: USERS_TTL_SEC,
    byInstance,
  };
}

module.exports = {
  client,
  initCache,
  healthCheck,
  getCachedFirstUser,
  setCachedFirstUser,
  invalidateFirstUser,
  getStats,
  firstUserKey,
  USERS_TTL_SEC,
};
