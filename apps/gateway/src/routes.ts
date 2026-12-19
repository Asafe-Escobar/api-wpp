/** HTTP API v1 for the CRM (docs/gateway-split.md). Private network or TLS, `Authorization: Bearer`. */
import { timingSafeEqual } from 'node:crypto';
import {
  createInstanceRequestSchema,
  optOutRequestSchema,
  pairRequestSchema,
  sendMessageRequestSchema,
  tenantRequestSchema,
  type HealthEvent,
} from '@iabio/gateway-contract';
import { verifyMetaSignature } from '@iabio/whatsapp-provider';
import { and, asc, eq, gt } from 'drizzle-orm';
import Fastify, { type FastifyInstance } from 'fastify';
import { z } from 'zod';
import type { Database } from './db/client.js';
import { healthEvents, instances, optOuts } from './db/schema.js';
import type { InstanceManager } from './instance-manager.js';
import type { OutboundJob } from './outbound.js';
import { admitMessage } from './send.js';
import { instanceView } from './views.js';

const sameToken = (a: string, b: string) => {
  const x = Buffer.from(a);
  const y = Buffer.from(b);
  return x.length === y.length && timingSafeEqual(x, y);
};

export interface RouteDeps {
  db: Database;
  token: string;
  manager: Pick<InstanceManager, 'requestPairing' | 'pause' | 'resume'>;
  enqueue(job: OutboundJob): Promise<void>;
  now?: () => Date;
  /** WhatsApp Cloud API webhook, test only (public: GET /webhook, POST /webhook). */
  cloud?: {
    verifyToken: string;
    /** X-Hub-Signature-256 is always checked: without it the route would be open. */
    appSecret: string;
    /** Runs after the 200 went out. */
    onEvent(payload: unknown): Promise<void>;
    onError?(err: unknown): void;
  };
}

export function buildServer(deps: RouteDeps): FastifyInstance {
  // No request logging: bodies carry phone numbers and message text.
  const app = Fastify({ logger: false, bodyLimit: 64 * 1024 });
  const now = deps.now ?? (() => new Date());

  app.get('/healthz', async () => ({ ok: true }));
  app.addHook('onRequest', async (req, reply) => {
    const path = req.url.split('?')[0];
    if (path === '/healthz' || (deps.cloud && path === '/webhook')) return;
    const h = req.headers.authorization ?? '';
    if (!h.startsWith('Bearer ') || !sameToken(h.slice(7), deps.token)) return reply.status(401).send({ error: 'unauthorized' });
  });
  app.setErrorHandler((err, _req, reply) => {
    if (err instanceof z.ZodError) return reply.status(400).send({ error: 'validation', issues: err.issues.map((i) => ({ path: i.path, message: i.message })) });
    const status = (err as { statusCode?: number }).statusCode;
    if (status && status < 500) return reply.status(status).send({ error: err instanceof Error ? err.message : 'error' });
    return reply.status(500).send({ error: 'internal error' });
  });

  const idParam = z.object({ id: z.uuid() });
  /** The instance must belong to the tenant of the request. */
  const own = async (id: string, tenantId: string) => {
    const [row] = await deps.db.select().from(instances).where(and(eq(instances.id, id), eq(instances.tenantId, tenantId)));
    if (!row) throw Object.assign(new Error('instance not found'), { statusCode: 404 });
    return row;
  };

  app.post('/v1/messages', async (req, reply) => {
    const r = await admitMessage(deps.db, sendMessageRequestSchema.parse(req.body), deps.enqueue, now());
    return reply.status(r.ok ? 202 : r.status).send(r.body);
  });

  app.get('/v1/instances', async (req) => {
    const { tenantId } = tenantRequestSchema.parse(req.query);
    const rows = await deps.db.select().from(instances).where(eq(instances.tenantId, tenantId)).orderBy(asc(instances.createdAt));
    return Promise.all(rows.map((i) => instanceView(deps.db, i, now())));
  });

  app.get('/v1/instances/:id', async (req) => {
    const { id } = idParam.parse(req.params);
    return instanceView(deps.db, await own(id, tenantRequestSchema.parse(req.query).tenantId), now());
  });

  app.post('/v1/instances', async (req, reply) => {
    const b = createInstanceRequestSchema.parse(req.body);
    const [row] = await deps.db
      .insert(instances)
      .values({ tenantId: b.tenantId, label: b.label ?? null, proxyIp: b.proxyIp ?? null, ...(b.timezone ? { timezone: b.timezone } : {}) })
      .returning();
    return reply.status(201).send(await instanceView(deps.db, row!, now()));
  });

  app.post('/v1/instances/:id/pair', async (req) => {
    const { id } = idParam.parse(req.params);
    const b = pairRequestSchema.parse(req.body);
    await own(id, b.tenantId);
    return deps.manager.requestPairing(id, b.method, b.phone);
  });

  app.post('/v1/instances/:id/pause', async (req) => {
    const { id } = idParam.parse(req.params);
    const { tenantId } = tenantRequestSchema.parse(req.body);
    await own(id, tenantId);
    await deps.manager.pause(id);
    return instanceView(deps.db, await own(id, tenantId), now());
  });

  app.post('/v1/instances/:id/resume', async (req) => {
    const { id } = idParam.parse(req.params);
    const { tenantId } = tenantRequestSchema.parse(req.body);
    await own(id, tenantId);
    await deps.manager.resume(id);
    return instanceView(deps.db, await own(id, tenantId), now());
  });

  app.get('/v1/instances/:id/health-events', async (req): Promise<HealthEvent[]> => {
    const { id } = idParam.parse(req.params);
    const q = tenantRequestSchema.extend({ since: z.iso.datetime().optional() }).parse(req.query);
    await own(id, q.tenantId);
    const since = q.since ? new Date(q.since) : new Date(now().getTime() - 7 * 86_400_000);
    const rows = await deps.db
      .select()
      .from(healthEvents)
      .where(and(eq(healthEvents.instanceId, id), gt(healthEvents.createdAt, since)))
      .orderBy(asc(healthEvents.createdAt))
      .limit(500);
    return rows.map((e) => ({
      id: e.id,
      instanceId: e.instanceId,
      signal: e.signal,
      action: e.actionTaken,
      value: e.value,
      threshold: e.threshold,
      details: e.details,
      createdAt: e.createdAt.toISOString(),
    }));
  });

  /** Immediate and permanent (SPEC 3.1.4). */
  app.post('/v1/contacts/opt-out', async (req) => {
    const b = optOutRequestSchema.parse(req.body);
    await deps.db.insert(optOuts).values({ tenantId: b.tenantId, phoneE164: b.phone, source: 'crm' }).onConflictDoNothing();
    return { optedOut: true };
  });

  const cloud = deps.cloud;
  if (cloud) {
    /** Meta verification: echo hub.challenge as plain text. */
    app.get('/webhook', async (req, reply) => {
      const q = req.query as Record<string, string | undefined>;
      if (q['hub.mode'] === 'subscribe' && sameToken(q['hub.verify_token'] ?? '', cloud.verifyToken)) {
        return reply.status(200).type('text/plain').send(q['hub.challenge'] ?? '');
      }
      return reply.status(403).send({ error: 'forbidden' });
    });
    app.register(async (s) => {
      // Raw body: the signature is over the exact bytes Meta sent.
      s.removeContentTypeParser('application/json');
      s.addContentTypeParser('application/json', { parseAs: 'buffer' }, (_req, body, done) => done(null, body));
      s.post('/webhook', { bodyLimit: 1024 * 1024 }, async (req, reply) => {
        const raw = Buffer.isBuffer(req.body) ? req.body : Buffer.alloc(0);
        if (!verifyMetaSignature(raw, req.headers['x-hub-signature-256'] as string | undefined, cloud.appSecret)) {
          return reply.status(401).send({ error: 'invalid signature' });
        }
        let payload: unknown;
        try {
          payload = JSON.parse(raw.toString('utf8'));
        } catch {
          return reply.status(400).send({ error: 'invalid json' });
        }
        reply.status(200).send('EVENT_RECEIVED');
        setImmediate(() => void cloud.onEvent(payload).catch((err) => cloud.onError?.(err)));
        return reply;
      });
    });
  }

  return app;
}
