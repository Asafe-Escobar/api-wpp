import { BaileysDriver } from '@iabio/whatsapp-provider';
import { Redis } from 'ioredis';
import { loadConfig } from './config.js';
import { createLogger } from './core/index.js';
import { createDb, runMigrations } from './db/client.js';
import { instances } from './db/schema.js';
import { dispatchWebhooks, purgeDeliveredWebhooks } from './events.js';
import { runGuard } from './guard.js';
import { handleInbound, handleReceipts } from './inbound.js';
import { InstanceManager } from './instance-manager.js';
import { buildServer } from './routes.js';
import { OutboundWorkers, dbWorkerDeps } from './runtime.js';

const GUARD_INTERVAL_MS = 3_600_000;
const WEBHOOK_INTERVAL_MS = 2_000;

async function main() {
  const config = loadConfig();
  const log = createLogger('gateway', { level: config.LOG_LEVEL });
  await runMigrations(config.DATABASE_URL);
  const { db, close: closeDb } = createDb(config.DATABASE_URL);
  const redis = new Redis(config.REDIS_URL, { maxRetriesPerRequest: null });

  let workers: OutboundWorkers | undefined;
  const manager = new InstanceManager({
    db,
    driver: new BaileysDriver(),
    sessionKeys: config.sessionKeys,
    log,
    onInbound: (tenantId, n) => handleInbound(db, tenantId, n),
    onStatus: (instanceId, ups) => handleReceipts(db, instanceId, ups),
    onConnected: (id) => workers?.ensure(id),
  });
  workers = new OutboundWorkers({ db, redis, deps: dbWorkerDeps(db, manager), log });

  // Every instance gets its worker (messages wait in the queue while it is not CONNECTED).
  for (const { id } of await db.select({ id: instances.id }).from(instances)) workers.ensure(id);
  await manager.restoreAll();

  let dispatching = false;
  const webhookTimer = setInterval(async () => {
    if (dispatching) return;
    dispatching = true;
    try {
      await dispatchWebhooks(db, { url: config.CRM_WEBHOOK_URL, secret: config.WEBHOOK_SECRET });
    } catch (err) {
      log.error({ err }, 'webhook dispatch failed');
    } finally {
      dispatching = false;
    }
  }, WEBHOOK_INTERVAL_MS);

  const guardTimer = setInterval(async () => {
    for (const i of await db.select({ id: instances.id }).from(instances)) {
      await runGuard(db, i.id).catch((err) => log.error({ err, instanceId: i.id }, 'number guard failed'));
    }
    await purgeDeliveredWebhooks(db).catch((err) => log.error({ err }, 'webhook purge failed'));
  }, GUARD_INTERVAL_MS);

  const server = buildServer({ db, token: config.GATEWAY_API_TOKEN, manager, enqueue: (job) => workers!.enqueue(job) });
  await server.listen({ host: config.GATEWAY_HOST, port: config.GATEWAY_PORT });
  log.info({ port: config.GATEWAY_PORT }, 'gateway listening');

  const shutdown = async () => {
    clearInterval(webhookTimer);
    clearInterval(guardTimer);
    await server.close();
    await workers?.close();
    redis.disconnect();
    await closeDb();
    process.exit(0);
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
