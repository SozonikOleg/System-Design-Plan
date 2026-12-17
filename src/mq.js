const amqp = require('amqplib');

const RABBITMQ_URL =
  process.env.RABBITMQ_URL || 'amqp://guest:guest@localhost:5672';

const VISITS_EXCHANGE = 'visits';
const VISITS_QUEUE = 'visits.write';
const VISITS_KEY = 'visit';

const ACTIONS_EXCHANGE = 'actions';
const ACTIONS_QUEUE = 'actions.log';
const ACTIONS_KEY = 'log';

const ACTION_DELAY_MS = Number(process.env.ACTION_LOG_DELAY_MS || 1000);

let connection = null;
let channel = null;
let published = 0;
let consumed = 0;
let actionsPublished = 0;
let actionsConsumed = 0;

async function initMq() {
  connection = await amqp.connect(RABBITMQ_URL);
  channel = await connection.createChannel();

  await channel.assertExchange(VISITS_EXCHANGE, 'direct', { durable: true });
  await channel.assertQueue(VISITS_QUEUE, { durable: true });
  await channel.bindQueue(VISITS_QUEUE, VISITS_EXCHANGE, VISITS_KEY);

  await channel.assertExchange(ACTIONS_EXCHANGE, 'direct', { durable: true });
  await channel.assertQueue(ACTIONS_QUEUE, { durable: true });
  await channel.bindQueue(ACTIONS_QUEUE, ACTIONS_EXCHANGE, ACTIONS_KEY);

  await channel.prefetch(10);

  connection.on('error', (err) => {
    console.error('RabbitMQ connection error:', err.message);
  });
  connection.on('close', () => {
    console.warn('RabbitMQ connection closed');
    channel = null;
    connection = null;
  });
}

async function publish(exchange, routingKey, payload) {
  if (!channel) throw new Error('RabbitMQ not ready');
  const ok = channel.publish(
    exchange,
    routingKey,
    Buffer.from(JSON.stringify(payload)),
    { persistent: true, contentType: 'application/json' }
  );
  if (!ok) {
    await new Promise((resolve) => channel.once('drain', resolve));
  }
}

async function publishVisit(event) {
  await publish(VISITS_EXCHANGE, VISITS_KEY, event);
  published += 1;
  return {
    exchange: VISITS_EXCHANGE,
    queue: VISITS_QUEUE,
    routingKey: VISITS_KEY,
  };
}

async function publishAction(event) {
  await publish(ACTIONS_EXCHANGE, ACTIONS_KEY, event);
  actionsPublished += 1;
  return {
    exchange: ACTIONS_EXCHANGE,
    queue: ACTIONS_QUEUE,
    routingKey: ACTIONS_KEY,
    delayMs: ACTION_DELAY_MS,
  };
}

async function startConsumer(queue, handler) {
  if (!channel) throw new Error('RabbitMQ not ready');
  await channel.consume(
    queue,
    async (msg) => {
      if (!msg) return;
      try {
        const event = JSON.parse(msg.content.toString());
        await handler(event);
        channel.ack(msg);
      } catch (err) {
        console.error(`MQ consumer [${queue}] failed:`, err.message);
        channel.nack(msg, false, true);
      }
    },
    { noAck: false }
  );
}

async function startVisitConsumer(handler) {
  await startConsumer(VISITS_QUEUE, async (event) => {
    await handler(event);
    consumed += 1;
  });
}

async function startActionConsumer(handler) {
  await startConsumer(ACTIONS_QUEUE, async (event) => {
    await new Promise((resolve) => setTimeout(resolve, ACTION_DELAY_MS));
    await handler(event);
    actionsConsumed += 1;
  });
}

async function healthCheck() {
  if (!channel) return false;
  try {
    await channel.checkQueue(VISITS_QUEUE);
    await channel.checkQueue(ACTIONS_QUEUE);
    return true;
  } catch {
    return false;
  }
}

async function getStats() {
  if (!channel) {
    return {
      ok: false,
      visits: { queue: VISITS_QUEUE, messages: 0, published, consumed },
      actions: {
        queue: ACTIONS_QUEUE,
        messages: 0,
        published: actionsPublished,
        consumed: actionsConsumed,
        delayMs: ACTION_DELAY_MS,
      },
    };
  }
  const [visitsQ, actionsQ] = await Promise.all([
    channel.checkQueue(VISITS_QUEUE),
    channel.checkQueue(ACTIONS_QUEUE),
  ]);
  return {
    ok: true,
    visits: {
      exchange: VISITS_EXCHANGE,
      queue: VISITS_QUEUE,
      messages: visitsQ.messageCount,
      consumers: visitsQ.consumerCount,
      published,
      consumed,
    },
    actions: {
      exchange: ACTIONS_EXCHANGE,
      queue: ACTIONS_QUEUE,
      messages: actionsQ.messageCount,
      consumers: actionsQ.consumerCount,
      published: actionsPublished,
      consumed: actionsConsumed,
      delayMs: ACTION_DELAY_MS,
    },
    // совместимость со старым dashboard
    exchange: VISITS_EXCHANGE,
    queue: VISITS_QUEUE,
    messages: visitsQ.messageCount,
    consumers: visitsQ.consumerCount,
    published,
    consumed,
  };
}

module.exports = {
  initMq,
  publishVisit,
  publishAction,
  startVisitConsumer,
  startActionConsumer,
  startConsumer,
  healthCheck,
  getStats,
  EXCHANGE: VISITS_EXCHANGE,
  QUEUE: VISITS_QUEUE,
  ACTIONS_QUEUE,
  ACTION_DELAY_MS,
};
