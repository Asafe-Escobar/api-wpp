import { createHmac, randomUUID } from 'node:crypto';
import { webhookEventSchema } from '@iabio/gateway-contract';
import { CloudApiError, cloudSocket, createCloudClient } from '@iabio/whatsapp-provider';
import { eq } from 'drizzle-orm';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { metaStatus, metaTextMessage } from '../scripts/meta-payloads.js';
import { CloudInstanceManager, handleCloudWebhook } from '../src/cloud.js';
import { createLogger } from '../src/core/index.js';
import type { Database } from '../src/db/client.js';
import { chats, instances, outboundMessages, webhookEvents } from '../src/db/schema.js';
import { buildServer } from '../src/routes.js';
import { T, createTestDb } from './helpers.js';

const TOKEN = 'x'.repeat(40);
const VERIFY = 'verify-me';
const SECRET = 'app-secret';
const PNID = '106540352242922';
const NOW = new Date('2026-12-18T15:00:00Z'); // 12:00 in São Paulo
const log = createLogger('test', { level: 'silent' });

let db: Database;
let close: () => Promise<void>;
const sock = cloudSocket(createCloudClient({ token: 't', phoneNumberId: '1', apiVersion: 'v25.0', fetch: (async () => new Response('{}')) as unknown as typeof fetch }));
let cloud: CloudInstanceManager;
let pending: Promise<void>[] = [];

beforeAll(async () => {
  ({ db, close } = await createTestDb());
  cloud = new CloudInstanceManager(db, sock, { tenantId: T, phoneNumberId: PNID });
  await cloud.init(new Date(NOW.getTime() - 40 * 86_400_000));
}, 60_000);
afterAll(() => close());

const app = () =>
  buildServer({
    db,
    token: TOKEN,
    manager: cloud,
    enqueue: async () => {},
    now: () => NOW,
    cloud: {
      verifyToken: VERIFY,
      appSecret: SECRET,
      onEvent: (p) => {
        const run = handleCloudWebhook(db, cloud, p, log);
        pending.push(run);
        return run;
      },
    },
  });
const sign = (body: string) => `sha256=${createHmac('sha256', SECRET).update(body).digest('hex')}`;
const postWebhook = (a: ReturnType<typeof app>, payload: unknown, signature?: string) => {
  const body = JSON.stringify(payload);
  return a.inject({ method: 'POST', url: '/webhook', headers: { 'content-type': 'application/json', 'x-hub-signature-256': signature ?? sign(body) }, payload: body });
};
const settle = async () => {
  await new Promise((r) => setImmediate(r));
  await Promise.all(pending);
  pending = [];
};
const events = async () => (await db.select().from(webhookEvents)).map((e) => webhookEventSchema.parse(e.payload));

describe('Cloud API instance', () => {
  it('is created by config, CONNECTED, and cannot be paired', async () => {
    const [i] = await db.select().from(instances).where(eq(instances.id, cloud.instanceId));
    expect(i).toMatchObject({ tenantId: T, label: 'cloud', status: 'CONNECTED' });
    await expect(cloud.requestPairing()).rejects.toMatchObject({ statusCode: 409 });
  });
});

describe('GET /webhook (Meta verification)', () => {
  it('echoes hub.challenge as plain text with the right token, else 403; no Bearer needed', async () => {
    const a = app();
    const ok = await a.inject({ method: 'GET', url: `/webhook?hub.mode=subscribe&hub.verify_token=${VERIFY}&hub.challenge=1158201444` });
    expect(ok.statusCode).toBe(200);
    expect(ok.headers['content-type']).toMatch(/^text\/plain/);
    expect(ok.body).toBe('1158201444');
    expect((await a.inject({ method: 'GET', url: '/webhook?hub.mode=subscribe&hub.verify_token=wrong&hub.challenge=1' })).statusCode).toBe(403);
    expect((await a.inject({ method: 'GET', url: `/webhook?hub.mode=unsubscribe&hub.verify_token=${VERIFY}&hub.challenge=1` })).statusCode).toBe(403);
    expect((await a.inject({ method: 'GET', url: `/v1/instances?tenantId=${T}` })).statusCode).toBe(401);
  });
});

describe('POST /webhook', () => {
  it('rejects a bad X-Hub-Signature-256', async () => {
    const r = await postWebhook(app(), metaTextMessage(PNID), 'sha256=00');
    expect(r.statusCode).toBe(401);
  });

  it('200 at once, then message.received once per message id (idempotent) and the chat is recorded', async () => {
    const a = app();
    const ts = Math.floor((NOW.getTime() - 60_000) / 1000);
    const payload = metaTextMessage(PNID, { id: 'wamid.IN1', from: '5511987654321', text: 'Oi, quero saber o preço', timestamp: ts });
    const r = await postWebhook(a, payload);
    expect(r.statusCode).toBe(200);
    await postWebhook(a, payload); // Meta redelivery
    await settle();
    const received = (await events()).filter((e) => e.type === 'message.received');
    expect(received).toHaveLength(1);
    expect(received[0]!.data).toMatchObject({ instanceId: cloud.instanceId, messageId: 'wamid.IN1', fromPhone: '+5511987654321', type: 'text', text: 'Oi, quero saber o preço' });
    const [chat] = await db.select().from(chats).where(eq(chats.instanceId, cloud.instanceId));
    expect(chat!.lastInboundAt!.getTime()).toBe(ts * 1000);
  });

  it('ignores other phone_number_ids', async () => {
    await postWebhook(app(), metaTextMessage('999', { id: 'wamid.OTHER' }));
    await settle();
    expect((await events()).some((e) => e.type === 'message.received' && e.data.messageId === 'wamid.OTHER')).toBe(false);
  });

  it('statuses go to the CRM as message.status (delivered, read, failed)', async () => {
    const crmMessageId = randomUUID();
    const [row] = await db
      .insert(outboundMessages)
      .values({ tenantId: T, instanceId: cloud.instanceId, crmMessageId, toPhone: '+5511987654321', kind: 'reply', status: 'sent', waMessageId: 'wamid.S1', sentAt: NOW })
      .returning();
    const a = app();
    await postWebhook(a, metaStatus(PNID, { id: 'wamid.S1', status: 'delivered' }));
    await postWebhook(a, metaStatus(PNID, { id: 'wamid.S1', status: 'read' }));
    await settle();
    const st = (await events()).filter((e) => e.type === 'message.status' && e.data.crmMessageId === crmMessageId).map((e) => (e.data as { status: string }).status);
    expect(st).toEqual(['delivered', 'read']);

    const failedCrm = randomUUID();
    await db.insert(outboundMessages).values({ tenantId: T, instanceId: cloud.instanceId, crmMessageId: failedCrm, toPhone: '+5511987654321', kind: 'reply', status: 'sent', waMessageId: 'wamid.S2', sentAt: NOW });
    await postWebhook(a, metaStatus(PNID, { id: 'wamid.S2', status: 'failed' }));
    await settle();
    const failed = (await events()).find((e) => e.type === 'message.status' && e.data.crmMessageId === failedCrm);
    expect(failed?.data).toMatchObject({ status: 'failed', reason: 'meta_131026' });
    expect(row).toBeDefined();
  });
});

describe('Graph API client', () => {
  it('POSTs messaging_product/to/type text with the Bearer token', async () => {
    const calls: Array<{ url: string; init: RequestInit }> = [];
    const client = createCloudClient({
      token: 'EAAG-secret',
      phoneNumberId: PNID,
      apiVersion: 'v25.0',
      fetch: (async (url: string, init: RequestInit) => {
        calls.push({ url, init });
        return new Response(JSON.stringify({ messaging_product: 'whatsapp', contacts: [{ input: '5511987654321', wa_id: '5511987654321' }], messages: [{ id: 'wamid.X' }] }), { status: 200 });
      }) as typeof fetch,
    });
    expect(await cloudSocket(client).sendText('5511987654321@s.whatsapp.net', 'Olá')).toEqual({ waMessageId: 'wamid.X' });
    expect(calls[0]!.url).toBe(`https://graph.facebook.com/v25.0/${PNID}/messages`);
    expect((calls[0]!.init.headers as Record<string, string>).Authorization).toBe('Bearer EAAG-secret');
    expect(JSON.parse(calls[0]!.init.body as string)).toMatchObject({ messaging_product: 'whatsapp', to: '5511987654321', type: 'text', text: { body: 'Olá' } });
  });

  it('turns Graph errors into CloudApiError without the token', async () => {
    const client = createCloudClient({
      token: 'EAAG-secret',
      phoneNumberId: PNID,
      apiVersion: 'v25.0',
      fetch: (async () =>
        new Response(JSON.stringify({ error: { message: 'Invalid OAuth access token.', type: 'OAuthException', code: 190, fbtrace_id: 'AbC' } }), { status: 401 })) as unknown as typeof fetch,
    });
    const err = await client.sendWhatsAppMessage('+5511987654321', 'x').catch((e: unknown) => e);
    expect(err).toBeInstanceOf(CloudApiError);
    expect(err).toMatchObject({ httpStatus: 401, code: 190, fbtraceId: 'AbC' });
    expect(String((err as Error).message)).not.toContain('EAAG-secret');
  });
});
