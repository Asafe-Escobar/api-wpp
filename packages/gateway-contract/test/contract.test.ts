import { describe, expect, it } from 'vitest';
import { sendMessageRequestSchema, signWebhook, verifyWebhook, webhookEventSchema } from '../src/index.js';

const T = '11111111-1111-4111-8111-111111111111';
const I = '22222222-2222-4222-8222-222222222222';

describe('gateway contract', () => {
  it('send request needs exactly one of text or media and an E.164 phone', () => {
    const base = { tenantId: T, toPhone: '+5511987654321', kind: 'reply', crmMessageId: I, contact: { optedOut: false, consentContact: false, hasReplied: true } };
    expect(sendMessageRequestSchema.safeParse({ ...base, text: 'oi' }).success).toBe(true);
    expect(sendMessageRequestSchema.safeParse(base).success).toBe(false);
    expect(sendMessageRequestSchema.safeParse({ ...base, text: 'oi', media: { type: 'image', url: 'https://x/y.jpg' } }).success).toBe(false);
    expect(sendMessageRequestSchema.safeParse({ ...base, text: 'oi', toPhone: '11987654321' }).success).toBe(false);
  });

  it('webhook envelope is discriminated by type', () => {
    const ev = { eventId: I, type: 'message.status', tenantId: T, occurredAt: new Date().toISOString(), data: { crmMessageId: I, instanceId: I, status: 'sent' } };
    expect(webhookEventSchema.parse(ev).type).toBe('message.status');
    expect(webhookEventSchema.safeParse({ ...ev, type: 'guard.event' }).success).toBe(false);
  });

  it('HMAC signature: valid, tampered, wrong secret, stale', () => {
    const now = new Date('2026-12-19T12:00:00Z');
    const body = JSON.stringify({ a: 1 });
    const sig = signWebhook(body, 'secret', now);
    expect(verifyWebhook(body, sig, 'secret', now)).toBe(true);
    expect(verifyWebhook(body + ' ', sig, 'secret', now)).toBe(false);
    expect(verifyWebhook(body, sig, 'other', now)).toBe(false);
    expect(verifyWebhook(body, sig, 'secret', new Date(now.getTime() + 301_000))).toBe(false);
    expect(verifyWebhook(body, 't=1,v1=zz', 'secret', now)).toBe(false);
    expect(verifyWebhook(body, undefined, 'secret', now)).toBe(false);
  });
});
