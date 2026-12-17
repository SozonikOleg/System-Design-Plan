const express = require('express');
const path = require('path');
const os = require('os');
const db = require('./db');
const cache = require('./cache');
const mq = require('./mq');

const app = express();
const PORT = process.env.PORT || 3000;
const INSTANCE_ID = process.env.INSTANCE_ID || os.hostname();
const MAX_LOG = 200;

const state = {
  total: 0,
  requests: [],
};

function shouldTrack(req) {
  const p = req.path;
  if (p.startsWith('/api/')) return false;
  if (p.startsWith('/vendor/')) return false;
  if (p === '/dashboard.html' || p === '/architecture.html' || p === '/health') return false;
  return true;
}

app.use((req, res, next) => {
  res.setHeader('X-Instance-Id', INSTANCE_ID);

  if (!shouldTrack(req)) {
    next();
    return;
  }

  const started = Date.now();
  res.on('finish', () => {
    state.total += 1;
    state.requests.unshift({
      id: `${INSTANCE_ID}-${state.total}-${started}`,
      instance: INSTANCE_ID,
      method: req.method,
      path: req.path,
      status: res.statusCode,
      ms: Date.now() - started,
      ip: req.headers['x-forwarded-for'] || req.socket.remoteAddress,
      at: new Date(started).toISOString(),
    });
    if (state.requests.length > MAX_LOG) {
      state.requests.length = MAX_LOG;
    }
  });

  next();
});

app.use(
  '/vendor/chart.js',
  express.static(path.join(__dirname, '../node_modules/chart.js/dist'))
);
app.use(express.static(path.join(__dirname, '../public')));

app.get('/', async (req, res) => {
  try {
    const route = db.describeRouting(INSTANCE_ID);
    await mq.publishVisit({
      instance: INSTANCE_ID,
      path: '/',
      shard: route.shard,
      at: new Date().toISOString(),
    });
    res.setHeader('X-Shard-Id', route.shard);
    res.setHeader('X-Via-MQ', 'rabbitmq');
    res
      .type('text/plain')
      .send(`Привет! (queued → ${route.shard})`);
  } catch (err) {
    console.error('MQ publish failed:', err.message);
    res.status(503).type('text/plain').send('Привет! (mq unavailable)');
  }
});

app.get('/health', async (req, res) => {
  let dbHealth = null;
  let redisOk = false;
  let mqOk = false;
  try {
    dbHealth = await db.healthCheck();
  } catch {
    dbHealth = null;
  }
  try {
    redisOk = await cache.healthCheck();
  } catch {
    redisOk = false;
  }
  try {
    mqOk = await mq.healthCheck();
  } catch {
    mqOk = false;
  }
  const shardsOk =
    Array.isArray(dbHealth?.shards) &&
    dbHealth.shards.length > 0 &&
    dbHealth.shards.every((s) => s.ok);
  const ok = shardsOk && redisOk && mqOk;
  res.status(ok ? 200 : 503).json({
    status: ok ? 'ok' : 'degraded',
    instance: INSTANCE_ID,
    db: shardsOk,
    postgres: dbHealth,
    redis: redisOk,
    rabbitmq: mqOk,
  });
});

app.get('/api/shards', async (req, res) => {
  try {
    const health = await db.healthCheck();
    const users = await db.listUsers();
    const byShard = {};
    for (const u of users) {
      if (!byShard[u.shard]) byShard[u.shard] = [];
      byShard[u.shard].push(u.name);
    }
    res.json({
      routing: health.sharding,
      visitRoute: db.describeRouting(INSTANCE_ID),
      shards: health.shards,
      usersByShard: byShard,
    });
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

app.get('/api/requests', (req, res) => {
  const since = req.query.since || '';
  let items = state.requests;
  if (since) {
    const idx = items.findIndex((r) => r.id === since);
    items = idx === -1 ? items : items.slice(0, idx);
  }
  res.json({
    instance: INSTANCE_ID,
    total: state.total,
    requests: items,
  });
});

app.get('/api/db/stats', async (req, res) => {
  try {
    const stats = await db.getVisitStats();
    res.json(stats);
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

app.get('/api/cache/stats', async (req, res) => {
  try {
    const stats = await cache.getStats();
    res.json(stats);
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

app.get('/api/mq/stats', async (req, res) => {
  try {
    const stats = await mq.getStats();
    res.json(stats);
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

async function enqueueUserAction(action, user, cacheStatus, details = {}) {
  const queuedAt = new Date().toISOString();
  await mq.publishAction({
    action,
    instance: INSTANCE_ID,
    userEmail: user?.email || null,
    userName: user?.name || null,
    cacheStatus: cacheStatus || null,
    details: {
      shard: user?.shard || null,
      ...details,
    },
    queuedAt,
  });
  return queuedAt;
}

// Все пользователи — scatter-gather; после отдачи — action в MQ → action_logs (+1с)
app.get('/api/users', async (req, res) => {
  try {
    const users = await db.listUsers();
    const shardIds = [...new Set(users.map((u) => u.shard))].join(',');
    res.setHeader('X-Cache', 'BYPASS');
    res.setHeader('X-Shards', shardIds || 'shard0,shard1');
    res.setHeader('X-Action-Queued', '1');
    res.json(users);

    // после отдачи: по одному действию на каждого юзера
    for (const user of users) {
      enqueueUserAction('user.served', user, 'BYPASS', {
        endpoint: '/api/users',
      }).catch((err) => console.error('action enqueue failed:', err.message));
    }
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

// Первый пользователь: кэш на инстанс; после отдачи — action в MQ → action_logs (+1с)
app.get('/api/users/first', async (req, res) => {
  try {
    const cached = await cache.getCachedFirstUser(INSTANCE_ID);
    if (cached) {
      res.setHeader('X-Cache', 'HIT');
      res.setHeader('X-Cache-Owner', INSTANCE_ID);
      if (cached.shard) res.setHeader('X-Shard-Id', cached.shard);
      res.setHeader('X-Action-Queued', '1');
      res.json(cached);
      enqueueUserAction('user.served', cached, 'HIT', {
        endpoint: '/api/users/first',
      }).catch((err) => console.error('action enqueue failed:', err.message));
      return;
    }

    const user = await db.getFirstUser();
    if (!user) {
      return res.status(404).json({ error: 'no users' });
    }

    await cache.setCachedFirstUser(INSTANCE_ID, user);
    res.setHeader('X-Cache', 'MISS');
    res.setHeader('X-Cache-Owner', INSTANCE_ID);
    res.setHeader('X-Shard-Id', user.shard);
    res.setHeader('X-Action-Queued', '1');
    res.json({ ...user, cachedBy: INSTANCE_ID });
    enqueueUserAction('user.served', user, 'MISS', {
      endpoint: '/api/users/first',
    }).catch((err) => console.error('action enqueue failed:', err.message));
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

app.get('/api/logs', async (req, res) => {
  try {
    const limit = Math.min(Number(req.query.limit) || 20, 100);
    const [logs, stats] = await Promise.all([
      db.listActionLogs(limit),
      db.getActionLogStats(),
    ]);
    res.json({ stats, delayMs: mq.ACTION_DELAY_MS, logs });
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

app.post('/api/cache/invalidate', async (req, res) => {
  try {
    await cache.invalidateFirstUser();
    res.json({ ok: true, invalidated: 'cache:users:first:*' });
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

app.post('/api/reset', (req, res) => {
  state.total = 0;
  state.requests = [];
  res.json({ ok: true, instance: INSTANCE_ID });
});

async function start() {
  for (let attempt = 1; attempt <= 20; attempt++) {
    try {
      await db.initDb();
      console.log(`DB ready on ${INSTANCE_ID}`);
      break;
    } catch (err) {
      console.warn(`DB init attempt ${attempt}/20 failed: ${err.message}`);
      if (attempt === 20) throw err;
      await new Promise((r) => setTimeout(r, 1000));
    }
  }

  for (let attempt = 1; attempt <= 20; attempt++) {
    try {
      await cache.initCache();
      console.log(`Redis ready on ${INSTANCE_ID}`);
      break;
    } catch (err) {
      console.warn(`Redis init attempt ${attempt}/20 failed: ${err.message}`);
      if (attempt === 20) throw err;
      await new Promise((r) => setTimeout(r, 1000));
    }
  }

  for (let attempt = 1; attempt <= 30; attempt++) {
    try {
      await mq.initMq();
      await mq.startVisitConsumer(async (event) => {
        await db.recordVisit(event.instance, event.path || '/');
      });
      await mq.startActionConsumer(async (event) => {
        await db.recordActionLog(event);
      });
      console.log(
        `RabbitMQ ready on ${INSTANCE_ID} (visits + actions, delay ${mq.ACTION_DELAY_MS}ms)`
      );
      break;
    } catch (err) {
      console.warn(`RabbitMQ init attempt ${attempt}/30 failed: ${err.message}`);
      if (attempt === 30) throw err;
      await new Promise((r) => setTimeout(r, 1000));
    }
  }

  app.listen(PORT, () => {
    console.log(`Server ${INSTANCE_ID} listening on port ${PORT}`);
  });
}

start().catch((err) => {
  console.error(err);
  process.exit(1);
});
