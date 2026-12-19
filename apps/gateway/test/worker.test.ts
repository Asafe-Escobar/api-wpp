import { describe, expect, it } from 'vitest';
import { MockDriver, type DriverSocket } from '@iabio/whatsapp-provider';
import { processOutbound, type ChatState, type InstanceState, type OutboundJob, type WorkerDeps } from '../src/outbound.js';

const T = '11111111-1111-4111-8111-111111111111';
const I = '22222222-2222-4222-8222-222222222222';
const NOW = new Date('2026-12-18T15:00:00Z'); // 12:00 in São Paulo
const DAY = 86_400_000;
const JID = '5511987654321@s.whatsapp.net';

interface Over {
  inst?: Partial<InstanceState>;
  chat?: Partial<ChatState> | null;
  row?: { status: string; newConversation: boolean } | null;
  optedOut?: boolean;
  minute?: number;
  now?: Date;
}

async function setup(over: Over = {}) {
  const driver = new MockDriver();
  driver.onOpen = () => {};
  const sock: DriverSocket = await driver.open({ instanceId: I, auth: { readCreds: async () => 'x' } as never, browser: ['a', 'b', 'c'], events: { onConnection() {}, onMessages() {} } });
  const sleeps: number[] = [];
  const ramp: string[] = [];
  let clock = (over.now ?? NOW).getTime();
  const deps: WorkerDeps = {
    now: () => new Date(clock),
    random: () => 0.5,
    sleep: async (ms) => {
      sleeps.push(ms);
      clock += ms;
    },
    instance: async () => ({
      tenantId: T, status: 'CONNECTED', connectedSince: new Date(NOW.getTime() - 40 * DAY), throttleFactor: 1, sendingPausedUntil: null,
      followupsPaused: false, hasRecentAlerts: false, dailyNewConversations: 0, timezone: 'America/Sao_Paulo', ...over.inst,
    }),
    message: async () => (over.row === undefined ? { status: 'queued', newConversation: true } : over.row),
    isOptedOut: async () => over.optedOut ?? false,
    chat: async () =>
      over.chat === null
        ? null
        : { replyJid: JID, lastInboundAt: new Date(clock - 500), lastInboundKey: { remoteJid: JID, id: 'IN1', fromMe: false }, ...over.chat },
    socket: () => sock,
    messagesLastMinute: async () => over.minute ?? 0,
    rampExceeded: async (id) => void ramp.push(id),
  };
  return { driver, deps, sleeps, ramp };
}

const job: OutboundJob = { outboundId: 'o1', tenantId: T, instanceId: I, toPhone: '+5511987654321', text: 'Oi! Posso te ajudar com o horário?', kind: 'reply', crmMessageId: 'c1' };

describe('OutboundQueue worker (SPEC section 3)', () => {
  it('sends like a person: read receipt, >= 2 s after the lead, typing presence, then text', async () => {
    const s = await setup();
    expect(await processOutbound(job, s.deps)).toEqual({ action: 'sent', waMessageId: 'MOCK1', newConversation: true });
    expect(s.driver.calls.map((c) => c.op)).toEqual(['read', 'presence', 'presence', 'sendText']);
    expect(s.driver.calls[1]!.args[0]).toBe('composing');
    expect(s.driver.calls[3]!.args).toEqual([JID, job.text]);
    expect(s.sleeps[0]).toBe(1500);
    expect(s.sleeps[1]).toBeGreaterThanOrEqual(1500);
    expect(s.sleeps[1]).toBeLessThanOrEqual(7500);
  });

  it('never sends a message that is no longer queued (idempotent retries)', async () => {
    const s = await setup({ row: { status: 'sent', newConversation: false } });
    expect(await processOutbound(job, s.deps)).toEqual({ action: 'skipped' });
    expect(s.driver.calls).toEqual([]);
  });

  it('blocks an opt-out that arrived after admission, and follow-ups once paused by the Guard', async () => {
    expect(await processOutbound(job, (await setup({ optedOut: true })).deps)).toEqual({ action: 'blocked', reason: 'opted_out' });
    expect(await processOutbound({ ...job, kind: 'followup' }, (await setup({ inst: { followupsPaused: true } })).deps)).toEqual({
      action: 'blocked',
      reason: 'followup_not_allowed',
    });
  });

  it('proactive messages wait for 08:00–20:00; a fresh reply does not', async () => {
    const night = new Date('2026-12-19T02:00:00Z'); // 23:00 local
    expect((await processOutbound(job, (await setup({ now: night })).deps)).action).toBe('sent');
    const out = await processOutbound({ ...job, kind: 'followup' }, (await setup({ now: night })).deps);
    expect(out).toMatchObject({ action: 'delay', reason: 'outside_hours' });
    expect((out as { until: Date }).until.toISOString()).toBe('2026-12-19T11:00:00.000Z');
    const stale = await setup({ now: night, chat: { lastInboundAt: new Date(night.getTime() - 2 * DAY) } });
    expect(await processOutbound(job, stale.deps)).toMatchObject({ action: 'delay', reason: 'outside_hours' });
  });

  it('keeps the message queued while the instance is not connected or sending is paused', async () => {
    expect(await processOutbound(job, (await setup({ inst: { status: 'PAUSED' } })).deps)).toMatchObject({ action: 'delay', reason: 'instance_paused' });
    const until = new Date(NOW.getTime() + 30 * 60_000);
    expect(await processOutbound(job, (await setup({ inst: { sendingPausedUntil: until } })).deps)).toEqual({ action: 'delay', until, reason: 'sending_paused' });
  });

  it('ramp: per-minute and daily ceilings keep messages in the queue (SPEC 3.2)', async () => {
    const week1 = { connectedSince: new Date(NOW.getTime() - 2 * DAY) };
    expect(await processOutbound(job, (await setup({ inst: week1, minute: 4 })).deps)).toMatchObject({ action: 'delay', reason: 'ramp_minute' });
    const daily = await setup({ inst: { ...week1, dailyNewConversations: 20 } });
    expect(await processOutbound(job, daily.deps)).toMatchObject({ action: 'delay', reason: 'ramp_daily' });
    expect(daily.ramp).toEqual([I]);
    const ongoing = await setup({ inst: { ...week1, dailyNewConversations: 20 }, row: { status: 'queued', newConversation: false } });
    expect((await processOutbound(job, ongoing.deps)).action).toBe('sent');
    expect(await processOutbound(job, (await setup({ inst: { ...week1, throttleFactor: 0.1 } })).deps)).toMatchObject({ action: 'delay', reason: 'throttled_to_zero' });
  });

  it('refuses a job whose tenant does not own the instance', async () => {
    const s = await setup({ inst: { tenantId: '33333333-3333-4333-8333-333333333333' } });
    expect(await processOutbound(job, s.deps)).toEqual({ action: 'blocked', reason: 'unknown_instance' });
  });
});
