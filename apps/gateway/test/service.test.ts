import { SIGNATURE_HEADER, verifyWebhook, webhookEventSchema, type SendMessageRequest } from '@iabio/gateway-contract';
import { normalizeInbound } from '@iabio/whatsapp-provider';
import { eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { Database } from '../src/db/client.js';
import { chats, instances, optOuts, outboundMessages, webhookEvents } from '../src/db/schema.js';
import { dispatchWebhooks, emit } from '../src/events.js';
import { evaluateGuard, runGuard, type GuardStats } from '../src/guard.js';
import { handleInbound, handleReceipts } from '../src/inbound.js';
import type { OutboundJob } from '../src/outbound.js';
import { applyOutcome } from '../src/runtime.js';
import { admitMessage } from '../src/send.js';
import { T, createTestDb, newInstance } from './helpers.js';

let db: Database;
let close: () => Promise<void>;
beforeAll(async () => ({ db, close } = await createTestDb()), 60_000);
afterAll(() => close());

const NOON = new Date('2026-12-18T15:00:00Z');
const NIGHT = new Date('2026-12-19T02:00:00Z');
const DAY = 86_400_000;
let phoneN = 0;
const phone = () => `+55119876${String(5000 + phoneN++).padStart(5, '0')}`;
const uuid = () => crypto.randomUUID();
const connected = (v: Partial<typeof instances.$inferInsert> = {}) => newInstance(db, { status: 'CONNECTED', connectedSince: new Date(NOON.getTime() - 40 * DAY), ...v });

async function inbound(instanceId: string, from: string, text = 'oi', id = uuid().slice(0, 12)) {
  const n = normalizeInbound(instanceId, { key: { id, remoteJid: `${from.slice(1)}@s.whatsapp.net` }, messageTimestamp: Math.floor(Date.now() / 1000), message: { conversation: text } })!;
  await handleInbound(db, T, n);
  return n;
}

const req = (over: Partial<SendMessageRequest> = {}): SendMessageRequest => ({
  tenantId: T,
  toPhone: '+5511900000000',
  text: 'Oi, tudo bem?',
  kind: 'reply',
  crmMessageId: uuid(),
  contact: { optedOut: false, consentContact: false, hasReplied: true },
  ...over,
});

let queued: OutboundJob[];
const enqueue = async (j: OutboundJob) => void queued.push(j);
beforeEach(() => {
  queued = [];
});

describe('admission of POST /v1/messages (SPEC 3)', () => {
  it('accepts a reply to a lead who wrote, idempotent by crmMessageId', async () => {
    const inst = await connected();
    const to = phone();
    await inbound(inst.id, to);
    const r = req({ instanceId: inst.id, toPhone: to });
    const a = await admitMessage(db, r, enqueue, NOON);
    expect(a).toMatchObject({ ok: true, body: { instanceId: inst.id } });
    expect(await admitMessage(db, r, enqueue, NOON)).toEqual(a);
    expect(queued).toHaveLength(1);
    expect(queued[0]).toMatchObject({ toPhone: to, text: r.text, kind: 'reply' });
  });

  it('refuses opt-outs (CRM flag or the gateway list), shorteners, cold outbound, media', async () => {
    const inst = await connected();
    const to = phone();
    await inbound(inst.id, to);
    const base = { instanceId: inst.id, toPhone: to };
    const reason = async (r: SendMessageRequest) => {
      const x = await admitMessage(db, r, enqueue, NOON);
      return x.ok ? 'accepted' : (x.body as { reason?: string }).reason;
    };
    expect(await reason(req({ ...base, contact: { optedOut: true, consentContact: false, hasReplied: true } }))).toBe('opted_out');
    expect(await reason(req({ ...base, text: 'veja bit.ly/x' }))).toBe('url_shortener');
    const { text: _t, ...noText } = req(base);
    expect(await reason({ ...noText, media: { type: 'image', url: 'https://x.test/a.jpg' } })).toBe('media_not_supported');
    const stranger = phone();
    const cold = { instanceId: inst.id, toPhone: stranger, contact: { optedOut: false, consentContact: true, hasReplied: false } };
    expect(await reason(req(cold))).toBe('cold_outbound');
    // only with allowColdOutbound AND consent, and never a link in the first message
    await db.update(instances).set({ allowColdOutbound: true }).where(eq(instances.id, inst.id));
    expect(await reason(req({ ...cold, text: 'veja https://site.com.br' }))).toBe('link_in_first_reply');
    expect(await reason(req(cold))).toBe('accepted');
    expect(await reason(req({ ...cold, toPhone: phone(), contact: { ...cold.contact, consentContact: false } }))).toBe('cold_outbound');
    await db.insert(optOuts).values({ tenantId: T, phoneE164: to, source: 'crm' });
    expect(await reason(req(base))).toBe('opted_out');
  });

  it('follow-ups: only after a reply, max 2 in 72 h, only 08:00–20:00', async () => {
    const inst = await connected();
    const to = phone();
    const f = (at = NOON) => admitMessage(db, req({ instanceId: inst.id, toPhone: to, kind: 'followup', contact: { optedOut: false, consentContact: false, hasReplied: false } }), enqueue, at);
    expect(await f()).toMatchObject({ ok: false, body: { reason: 'followup_not_allowed' } });
    await inbound(inst.id, to);
    const night = await f(NIGHT);
    expect(night).toMatchObject({ ok: false, body: { reason: 'outside_hours', retryAt: '2026-12-19T11:00:00.000Z' } });
    expect((await f()).ok).toBe(true);
    expect((await f()).ok).toBe(true);
    expect(await f()).toMatchObject({ ok: false, body: { reason: 'followup_limit' } });
  });

  it('routing: sticks to the number the lead talks to, else < 60% of the ceiling, else ramp_full', async () => {
    const tenant = uuid();
    const mk = (count: number) =>
      newInstance(db, { tenantId: tenant, status: 'CONNECTED', connectedSince: new Date(NOON.getTime() - 2 * DAY), dailyNewConvoCount: count, dailyNewConvoDate: '2026-12-18' });
    const a = await mk(12); // week 1: ceiling 20, routing 12 → full for new leads
    const b = await mk(5);
    const r = (to: string) => admitMessage(db, req({ tenantId: tenant, toPhone: to, contact: { optedOut: false, consentContact: true, hasReplied: true } }), enqueue, NOON);
    expect(await r(phone())).toMatchObject({ ok: true, body: { instanceId: b.id } });
    // a lead already chatting on A stays on A
    const lead = phone();
    await db.insert(chats).values({ tenantId: tenant, instanceId: a.id, phoneE164: lead, replyJid: 'x', lastInboundAt: NOON });
    expect(await r(lead)).toMatchObject({ ok: true, body: { instanceId: a.id } });
    await db.update(instances).set({ dailyNewConvoCount: 12 }).where(eq(instances.id, b.id));
    expect(await r(phone())).toMatchObject({ ok: false, body: { reason: 'ramp_full' } });
    await db.update(instances).set({ status: 'PAUSED' }).where(eq(instances.tenantId, tenant));
    expect(await r(phone())).toMatchObject({ ok: false, body: { reason: 'instance_unavailable' } });
    expect(await admitMessage(db, req({ tenantId: tenant, instanceId: a.id, toPhone: lead }), enqueue, NOON)).toMatchObject({ ok: false, body: { reason: 'instance_paused' } });
  });

  it('another tenant cannot use the instance', async () => {
    const inst = await connected();
    expect(await admitMessage(db, req({ tenantId: uuid(), instanceId: inst.id }), enqueue, NOON)).toMatchObject({ ok: false, status: 404 });
  });
});

describe('inbound, receipts and webhooks', () => {
  it('message.received once per WhatsApp message; opt-out keyword blocks the phone + contact.opted_out', async () => {
    const inst = await connected();
    const to = phone();
    await inbound(inst.id, to, 'oi', 'WA1');
    await inbound(inst.id, to, 'oi', 'WA1'); // redelivery
    await inbound(inst.id, to, 'Por favor, PARE de mandar mensagem', 'WA2');
    const evs = (await db.select().from(webhookEvents)).map((e) => webhookEventSchema.parse(e.payload)).filter((e) => JSON.stringify(e.data).includes(to.slice(1)));
    expect(evs.map((e) => e.type)).toEqual(['message.received', 'message.received', 'contact.opted_out']);
    const [o] = await db.select().from(optOuts).where(eq(optOuts.phoneE164, to));
    expect(o).toMatchObject({ source: 'keyword', instanceId: inst.id });
    const [c] = await db.select().from(chats).where(eq(chats.phoneE164, to));
    expect(c!.lastInboundKey).toMatchObject({ id: 'WA2' });
  });

  it('sent → delivered → read, never downgraded, with crmMessageId', async () => {
    const inst = await connected();
    const to = phone();
    await inbound(inst.id, to);
    const r = req({ instanceId: inst.id, toPhone: to });
    await admitMessage(db, r, enqueue, NOON);
    await applyOutcome(db, queued[0]!, { action: 'sent', waMessageId: 'OUT1', newConversation: true });
    await handleReceipts(db, inst.id, [{ waMessageId: 'OUT1', status: 'read' }]);
    await handleReceipts(db, inst.id, [{ waMessageId: 'OUT1', status: 'delivered' }]);
    const [m] = await db.select().from(outboundMessages).where(eq(outboundMessages.crmMessageId, r.crmMessageId));
    expect(m!.status).toBe('read');
    const statuses = (await db.select().from(webhookEvents))
      .map((e) => webhookEventSchema.parse(e.payload))
      .flatMap((e) => (e.type === 'message.status' && e.data.crmMessageId === r.crmMessageId ? [e.data.status] : []));
    expect(statuses).toEqual(['sent', 'read']);
    const [i] = await db.select().from(instances).where(eq(instances.id, inst.id));
    expect(i!.dailyNewConvoCount).toBe(1);
  });

  it('dispatcher signs with HMAC, retries with backoff, keeps the same eventId', async () => {
    await db.delete(webhookEvents);
    await emit(db, T, 'contact.opted_out', { instanceId: uuid(), phone: '+5511900000001', source: 'keyword' });
    const calls: { body: string; sig: string }[] = [];
    let fail = true;
    const fetch = (async (_url: string, init: RequestInit) => {
      calls.push({ body: init.body as string, sig: (init.headers as Record<string, string>)[SIGNATURE_HEADER]! });
      return new Response(null, { status: fail ? 503 : 204 });
    }) as typeof globalThis.fetch;
    const opts = { url: 'https://crm.test/internal/gateway/events', secret: 's'.repeat(32), fetch };
    expect(await dispatchWebhooks(db, opts)).toEqual({ delivered: 0, failed: 1 });
    expect(await dispatchWebhooks(db, opts)).toEqual({ delivered: 0, failed: 0 }); // backoff: not due yet
    fail = false;
    expect(await dispatchWebhooks(db, { ...opts, now: () => new Date(Date.now() + 5_000) })).toEqual({ delivered: 1, failed: 0 });
    expect(calls).toHaveLength(2);
    expect(JSON.parse(calls[0]!.body).eventId).toBe(JSON.parse(calls[1]!.body).eventId);
    expect(verifyWebhook(calls[1]!.body, calls[1]!.sig, opts.secret, new Date(Date.now() + 5_000))).toBe(true);
  });
});

describe('Number Guard (SPEC 3.6)', () => {
  const base: GuardStats = { outboundConversations: 20, unansweredConversations: 2, activeConversations: 100, optOuts: 0, failures24h: 0, failuresDailyAvg7d: 0 };
  it('thresholds', () => {
    expect(evaluateGuard(base)).toEqual([]);
    expect(evaluateGuard({ ...base, unansweredConversations: 7 }).map((a) => a.action)).toEqual(['throttle']);
    expect(evaluateGuard({ ...base, unansweredConversations: 6 })).toEqual([]);
    expect(evaluateGuard({ ...base, outboundConversations: 5, unansweredConversations: 5 })).toEqual([]);
    expect(evaluateGuard({ ...base, optOuts: 3 }).map((a) => a.action)).toEqual(['pause_followups']);
    expect(evaluateGuard({ ...base, failures24h: 10, failuresDailyAvg7d: 2 }).map((a) => a.action)).toEqual(['pause_sending_1h']);
    expect(evaluateGuard({ ...base, failures24h: 3 })).toEqual([]);
  });

  it('computes stats from the gateway tables and applies the actions with events', async () => {
    const inst = await connected();
    const now = new Date();
    for (let n = 0; n < 14; n++) {
      const to = phone();
      await db.insert(chats).values({ tenantId: T, instanceId: inst.id, phoneE164: to, replyJid: 'x', lastInboundAt: new Date(now.getTime() - 30 * 60_000), lastOutboundAt: now });
      await db.insert(outboundMessages).values({
        tenantId: T, instanceId: inst.id, crmMessageId: uuid(), toPhone: to, kind: 'reply',
        status: n < 4 ? 'failed' : 'sent', sentAt: n < 4 ? null : new Date(now.getTime() - 20 * 60_000),
      });
      if (n >= 12) await db.update(chats).set({ lastInboundAt: now }).where(eq(chats.phoneE164, to));
      if (n === 0) await db.insert(optOuts).values({ tenantId: T, phoneE164: to, source: 'keyword' });
    }
    const actions = await runGuard(db, inst.id);
    expect(actions.map((a) => a.action).sort()).toEqual(['pause_followups', 'pause_sending_1h', 'throttle']);
    const [after] = await db.select().from(instances).where(eq(instances.id, inst.id));
    expect(after).toMatchObject({ throttleFactor: 0.5, followupsPaused: true });
    expect(after!.sendingPausedUntil!.getTime()).toBeGreaterThan(Date.now() + 3_500_000);
    const guardEvents = (await db.select().from(webhookEvents))
      .map((e) => webhookEventSchema.parse(e.payload))
      .filter((e) => e.type === 'guard.event' && e.data.instanceId === inst.id);
    expect(guardEvents).toHaveLength(3);
  });
});
