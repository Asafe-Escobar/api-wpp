import { healthEventSchema, instanceSchema, pairingPayloadSchema } from '@iabio/gateway-contract';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Database } from '../src/db/client.js';
import { optOuts } from '../src/db/schema.js';
import { recordHealth } from '../src/events.js';
import type { OutboundJob } from '../src/outbound.js';
import { buildServer } from '../src/routes.js';
import { T, T2, createTestDb } from './helpers.js';

const TOKEN = 'x'.repeat(40);
let db: Database;
let close: () => Promise<void>;
beforeAll(async () => ({ db, close } = await createTestDb()), 60_000);
afterAll(() => close());

const queued: OutboundJob[] = [];
const app = () =>
  buildServer({
    db,
    token: TOKEN,
    manager: {
      requestPairing: async () => ({ method: 'qr', qr: 'QR', expiresAt: new Date().toISOString() }),
      pause: async () => {},
      resume: async () => {},
    },
    enqueue: async (j) => void queued.push(j),
    now: () => new Date('2026-12-18T15:00:00Z'), // 12:00 local
  });
const auth = { authorization: `Bearer ${TOKEN}` };

describe('HTTP API v1', () => {
  it('requires the token (except /healthz)', async () => {
    const a = app();
    expect((await a.inject({ method: 'GET', url: `/v1/instances?tenantId=${T}` })).statusCode).toBe(401);
    expect((await a.inject({ method: 'GET', url: `/v1/instances?tenantId=${T}`, headers: { authorization: 'Bearer nope' } })).statusCode).toBe(401);
    expect((await a.inject({ method: 'GET', url: '/healthz' })).statusCode).toBe(200);
  });

  it('instances: create, list, get, pair, pause, health-events — all in the contract shape; 404 for another tenant', async () => {
    const a = app();
    const created = await a.inject({ method: 'POST', url: '/v1/instances', headers: auth, payload: { tenantId: T, label: 'Recepção' } });
    expect(created.statusCode).toBe(201);
    const inst = instanceSchema.parse(created.json());
    expect(inst).toMatchObject({ status: 'DISCONNECTED', healthStatus: 'ok', label: 'Recepção' });
    const list = await a.inject({ method: 'GET', url: `/v1/instances?tenantId=${T}`, headers: auth });
    expect(instanceSchema.array().parse(list.json()).map((i) => i.id)).toContain(inst.id);
    expect((await a.inject({ method: 'GET', url: `/v1/instances?tenantId=${T2}`, headers: auth })).json()).toEqual([]);
    expect((await a.inject({ method: 'GET', url: `/v1/instances/${inst.id}?tenantId=${T2}`, headers: auth })).statusCode).toBe(404);
    expect(instanceSchema.parse((await a.inject({ method: 'GET', url: `/v1/instances/${inst.id}?tenantId=${T}`, headers: auth })).json()).id).toBe(inst.id);

    const pair = await a.inject({ method: 'POST', url: `/v1/instances/${inst.id}/pair`, headers: auth, payload: { tenantId: T, method: 'qr' } });
    expect(pairingPayloadSchema.parse(pair.json()).method).toBe('qr');
    expect((await a.inject({ method: 'POST', url: `/v1/instances/${inst.id}/pair`, headers: auth, payload: { tenantId: T2, method: 'qr' } })).statusCode).toBe(404);
    expect((await a.inject({ method: 'POST', url: `/v1/instances/${inst.id}/pause`, headers: auth, payload: { tenantId: T } })).statusCode).toBe(200);
    expect((await a.inject({ method: 'POST', url: `/v1/instances/${inst.id}/resume`, headers: auth, payload: { tenantId: T2 } })).statusCode).toBe(404);

    await recordHealth(db, { tenantId: T, instanceId: inst.id, signal: 'send_failures', action: 'pause_sending_1h', value: 10, threshold: 3 });
    const he = await a.inject({ method: 'GET', url: `/v1/instances/${inst.id}/health-events?tenantId=${T}&since=2026-01-01T00:00:00Z`, headers: auth });
    expect(healthEventSchema.array().parse(he.json())).toMatchObject([{ signal: 'send_failures', action: 'pause_sending_1h', value: 10 }]);
  });

  it('POST /v1/messages: 400 invalid, 409 with reason, 202 enqueued; opt-out route blocks the phone', async () => {
    const a = app();
    const inst = instanceSchema.parse((await a.inject({ method: 'POST', url: '/v1/instances', headers: auth, payload: { tenantId: T } })).json());
    const msg = {
      tenantId: T, instanceId: inst.id, toPhone: '+5511987650001', text: 'oi', kind: 'reply',
      crmMessageId: crypto.randomUUID(), contact: { optedOut: false, consentContact: false, hasReplied: true },
    };
    expect((await a.inject({ method: 'POST', url: '/v1/messages', headers: auth, payload: { ...msg, toPhone: '11987650001' } })).statusCode).toBe(400);
    const ok = await a.inject({ method: 'POST', url: '/v1/messages', headers: auth, payload: msg });
    expect(ok.statusCode).toBe(202);
    expect(ok.json()).toEqual({ jobId: queued[0]!.outboundId, instanceId: inst.id });
    const opt = await a.inject({ method: 'POST', url: '/v1/contacts/opt-out', headers: auth, payload: { tenantId: T, phone: '+5511987650001' } });
    expect(opt.json()).toEqual({ optedOut: true });
    expect(await db.select().from(optOuts)).toHaveLength(1);
    const again = await a.inject({ method: 'POST', url: '/v1/messages', headers: auth, payload: { ...msg, crmMessageId: crypto.randomUUID() } });
    expect(again.statusCode).toBe(409);
    expect(again.json()).toEqual({ error: 'rejected', reason: 'opted_out' });
  });
});
