import { BaileysDriver, CloudApiError, cloudSocket, createCloudClient, type DriverSocket } from '@iabio/whatsapp-provider';
import { Redis } from 'ioredis';
import { CloudInstanceManager, handleCloudWebhook } from './cloud.js';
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

  const cloudApi = config.WHATSAPP_PROVIDER === 'cloud';
  let workers: OutboundWorkers | undefined;
  let manager: Pick<InstanceManager, 'socket' | 'requestPairing' | 'pause' | 'resume'>;
  let cloud: CloudInstanceManager | undefined;
  if (cloudApi) {
    const client = createCloudClient({ token: config.WHATSAPP_TOKEN!, phoneNumberId: config.WHATSAPP_PHONE_NUMBER_ID!, apiVersion: config.WHATSAPP_API_VERSION });
    const base = cloudSocket(client);
    const sock: DriverSocket = {
      ...base,
      sendText: (jid, text) =>
        base.sendText(jid, text).catch((err) => {
          // Graph API error: status, code and trace id only (never the token or the text).
          if (err instanceof CloudApiError) log.error({ httpStatus: err.httpStatus, code: err.code, fbtraceId: err.fbtraceId, msg: err.message }, 'cloud send failed');
          throw err;
        }),
    };
    cloud = new CloudInstanceManager(db, sock, { tenantId: config.CLOUD_TENANT_ID!, phoneNumberId: config.WHATSAPP_PHONE_NUMBER_ID! });
    await cloud.init();
    manager = cloud;
  } else {
    const baileys = new InstanceManager({
      db,
      driver: new BaileysDriver(),
      sessionKeys: config.sessionKeys,
      log,
      onInbound: (tenantId, n) => handleInbound(db, tenantId, n),
      onStatus: (instanceId, ups) => handleReceipts(db, instanceId, ups),
      onConnected: (id) => workers?.ensure(id),
    });
    manager = baileys;
    await baileys.restoreAll();
  }
  workers = new OutboundWorkers({ db, redis, deps: dbWorkerDeps(db, manager), log });

  // Every instance gets its worker (messages wait in the queue while it is not CONNECTED).
  for (const { id } of await db.select({ id: instances.id }).from(instances)) workers.ensure(id);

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

  const c = cloud;
  const server = buildServer({
    db,
    token: config.GATEWAY_API_TOKEN,
    manager,
    enqueue: (job) => workers!.enqueue(job),
    ...(c
      ? {
          cloud: {
            verifyToken: config.WEBHOOK_VERIFY_TOKEN!,
            ...(config.META_APP_SECRET ? { appSecret: config.META_APP_SECRET } : {}),
            onEvent: (payload: unknown) => handleCloudWebhook(db, c, payload, log),
            onError: (err: unknown) => log.error({ err }, 'cloud webhook processing failed'),
          },
        }
      : {}),
  });
  await server.listen({ host: config.GATEWAY_HOST, port: config.GATEWAY_PORT });
  log.info({ port: config.GATEWAY_PORT, provider: config.WHATSAPP_PROVIDER }, 'gateway listening');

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
