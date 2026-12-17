const { Pool } = require('pg');

function makePool(url) {
  return new Pool({
    connectionString: url,
    max: 8,
    idleTimeoutMillis: 30_000,
  });
}

function buildShards() {
  const defs = [
    {
      id: 'shard0',
      writeUrl:
        process.env.SHARD0_WRITE_URL ||
        process.env.DATABASE_URL ||
        'postgresql://app:app@localhost:5432/system_design',
      readUrl:
        process.env.SHARD0_READ_URL ||
        process.env.DATABASE_READ_URL ||
        process.env.SHARD0_WRITE_URL ||
        process.env.DATABASE_URL ||
        'postgresql://app:app@localhost:5432/system_design',
    },
    {
      id: 'shard1',
      writeUrl:
        process.env.SHARD1_WRITE_URL ||
        'postgresql://app:app@localhost:5433/system_design',
      readUrl:
        process.env.SHARD1_READ_URL ||
        process.env.SHARD1_WRITE_URL ||
        'postgresql://app:app@localhost:5433/system_design',
    },
  ];

  return defs.map((d) => ({
    id: d.id,
    write: makePool(d.writeUrl),
    read: makePool(d.readUrl),
  }));
}

const shards = buildShards();
const SHARD_COUNT = shards.length;

// Тот же алгоритм, что на dashboard: hash(key) % N
function shardIndex(key) {
  let h = 0;
  const s = String(key);
  for (let i = 0; i < s.length; i += 1) {
    h = (Math.imul(h, 31) + s.charCodeAt(i)) >>> 0;
  }
  return h % SHARD_COUNT;
}

function shardFor(key) {
  const index = shardIndex(key);
  return { index, shard: shards[index] };
}

async function initSchema(pool) {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS visits (
      id BIGSERIAL PRIMARY KEY,
      instance TEXT NOT NULL,
      path TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS users (
      id BIGSERIAL PRIMARY KEY,
      email TEXT NOT NULL UNIQUE,
      name TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS action_logs (
      id BIGSERIAL PRIMARY KEY,
      action TEXT NOT NULL,
      instance TEXT NOT NULL,
      user_email TEXT,
      user_name TEXT,
      cache_status TEXT,
      details JSONB NOT NULL DEFAULT '{}'::jsonb,
      queued_at TIMESTAMPTZ NOT NULL,
      written_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
}

async function initDb() {
  const seedUsers = [
    { email: 'oleg@example.com', name: 'Oleg' },
    { email: 'ivan@example.com', name: 'Ivan' },
    { email: 'anna@example.com', name: 'Anna' },
    { email: 'maria@example.com', name: 'Maria' },
  ];

  for (const s of shards) {
    for (let attempt = 1; attempt <= 5; attempt += 1) {
      try {
        await initSchema(s.write);
        break;
      } catch (err) {
        // concurrent CREATE TABLE from several apps
        if (attempt === 5) throw err;
        await new Promise((r) => setTimeout(r, 200 * attempt));
      }
    }
  }

  for (const user of seedUsers) {
    const { shard } = shardFor(user.email);
    await shard.write.query(
      `
      INSERT INTO users (email, name)
      VALUES ($1, $2)
      ON CONFLICT (email) DO NOTHING
    `,
      [user.email, user.name]
    );
  }
}

async function listUsers() {
  const rows = await Promise.all(
    shards.map(async (s) => {
      const result = await s.read.query(
        `SELECT id, email, name, created_at FROM users ORDER BY id`
      );
      return result.rows.map((row) => ({ ...row, shard: s.id }));
    })
  );
  return rows
    .flat()
    .sort((a, b) => String(a.email).localeCompare(String(b.email)));
}

async function getFirstUser() {
  const candidates = await Promise.all(
    shards.map(async (s) => {
      const result = await s.read.query(
        `SELECT id, email, name, created_at FROM users ORDER BY id ASC LIMIT 1`
      );
      if (!result.rows[0]) return null;
      return { ...result.rows[0], shard: s.id };
    })
  );

  const present = candidates.filter(Boolean);
  if (!present.length) return null;

  present.sort((a, b) => {
    const ta = new Date(a.created_at).getTime();
    const tb = new Date(b.created_at).getTime();
    if (ta !== tb) return ta - tb;
    return String(a.email).localeCompare(String(b.email));
  });
  return present[0];
}

async function recordVisit(instance, path) {
  const { shard } = shardFor(instance);
  const result = await shard.write.query(
    `INSERT INTO visits (instance, path)
     VALUES ($1, $2)
     RETURNING id, instance, path, created_at`,
    [instance, path]
  );
  return { ...result.rows[0], shard: shard.id };
}

async function recordActionLog(event) {
  const key = event.userEmail || event.instance || 'unknown';
  const { shard } = shardFor(key);
  const result = await shard.write.query(
    `INSERT INTO action_logs
       (action, instance, user_email, user_name, cache_status, details, queued_at)
     VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::timestamptz)
     RETURNING id, action, instance, user_email, user_name, cache_status,
               details, queued_at, written_at`,
    [
      event.action,
      event.instance,
      event.userEmail || null,
      event.userName || null,
      event.cacheStatus || null,
      JSON.stringify(event.details || {}),
      event.queuedAt || new Date().toISOString(),
    ]
  );
  return { ...result.rows[0], shard: shard.id };
}

async function listActionLogs(limit = 20) {
  const rows = await Promise.all(
    shards.map(async (s) => {
      const result = await s.read.query(
        `SELECT id, action, instance, user_email, user_name, cache_status,
                details, queued_at, written_at
         FROM action_logs
         ORDER BY written_at DESC
         LIMIT $1`,
        [limit]
      );
      return result.rows.map((row) => ({ ...row, shard: s.id }));
    })
  );
  return rows
    .flat()
    .sort(
      (a, b) =>
        new Date(b.written_at).getTime() - new Date(a.written_at).getTime()
    )
    .slice(0, limit);
}

async function getActionLogStats() {
  const parts = await Promise.all(
    shards.map(async (s) => {
      const result = await s.read.query(
        `SELECT COUNT(*)::int AS total FROM action_logs`
      );
      return { shard: s.id, total: result.rows[0].total };
    })
  );
  return {
    total: parts.reduce((sum, p) => sum + p.total, 0),
    shards: parts,
  };
}

async function getVisitStats() {
  const parts = await Promise.all(
    shards.map(async (s) => {
      const result = await s.read.query(`
        SELECT
          COUNT(*)::int AS total,
          COUNT(*) FILTER (WHERE instance = 'app1')::int AS app1,
          COUNT(*) FILTER (WHERE instance = 'app2')::int AS app2,
          COUNT(*) FILTER (WHERE instance = 'app3')::int AS app3
        FROM visits
      `);
      return { shard: s.id, ...result.rows[0] };
    })
  );

  return {
    total: parts.reduce((sum, p) => sum + p.total, 0),
    app1: parts.reduce((sum, p) => sum + p.app1, 0),
    app2: parts.reduce((sum, p) => sum + p.app2, 0),
    app3: parts.reduce((sum, p) => sum + p.app3, 0),
    shards: parts,
  };
}

async function checkNode(pool, expectReplica) {
  try {
    const result = await pool.query(
      `SELECT pg_is_in_recovery() AS in_recovery, inet_server_addr()::text AS addr`
    );
    const inRecovery = !!result.rows[0].in_recovery;
    return {
      ok: expectReplica ? inRecovery : !inRecovery,
      is_primary: !inRecovery,
      is_replica: inRecovery,
      addr: result.rows[0].addr || null,
    };
  } catch {
    return {
      ok: false,
      is_primary: false,
      is_replica: false,
      addr: null,
    };
  }
}

async function healthCheck() {
  const shardHealth = await Promise.all(
    shards.map(async (s) => {
      const [primary, replica] = await Promise.all([
        checkNode(s.write, false),
        checkNode(s.read, true),
      ]);
      return {
        id: s.id,
        ok: primary.ok && replica.ok,
        primary,
        replica,
      };
    })
  );

  return {
    sharding: {
      count: SHARD_COUNT,
      key: 'hash(key) % 2',
      users: 'email',
      visits: 'instance',
    },
    shards: shardHealth,
    // совместимость со старым dashboard
    primary: shardHealth[0]?.primary || { ok: false },
    replica: shardHealth[0]?.replica || { ok: false },
  };
}

function describeRouting(key) {
  const { index, shard } = shardFor(key);
  return { key, shard: shard.id, index };
}

module.exports = {
  shards,
  shardIndex,
  shardFor,
  describeRouting,
  initDb,
  listUsers,
  getFirstUser,
  recordVisit,
  recordActionLog,
  listActionLogs,
  getActionLogStats,
  getVisitStats,
  healthCheck,
};
