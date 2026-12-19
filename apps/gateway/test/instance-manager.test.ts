import { webhookEventSchema } from '@iabio/gateway-contract';
import { MockDriver, type NormalizedInbound } from '@iabio/whatsapp-provider';
import { eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createLogger } from '../src/core/index.js';
import type { Database } from '../src/db/client.js';
import { healthEvents, instances, sessions, webhookEvents } from '../src/db/schema.js';
import { InstanceManager, MAX_RECONNECTS, backoffMs } from '../src/instance-manager.js';
import { createTestDb, newInstance, sessionKeys, tick } from './helpers.js';

let db: Database;
let close: () => Promise<void>;
beforeAll(async () => ({ db, close } = await createTestDb()), 60_000);
afterAll(() => close());

let driver: MockDriver;
let timers: { ms: number; fn: () => void }[];
let inbound: NormalizedInbound[];
let connected: string[];
let manager: InstanceManager;

beforeEach(() => {
  driver = new MockDriver();
  timers = [];
  inbound = [];
  connected = [];
  manager = new InstanceManager({
    db,
    driver,
    sessionKeys,
    log: createLogger('test', { level: 'silent' }),
    onInbound: async (_t, n) => void inbound.push(n),
    onStatus: async () => {},
    onConnected: (id) => void connected.push(id),
    setTimer: (fn, ms) => void timers.push({ fn, ms }),
  });
});

const statusOf = async (id: string) => (await db.select().from(instances).where(eq(instances.id, id)))[0]!;
const webhooksFor = async (id: string) =>
  (await db.select().from(webhookEvents)).map((e) => webhookEventSchema.parse(e.payload)).filter((e) => 'instanceId' in e.data && e.data.instanceId === id);

describe('pairing (manual only, QR never in a loop)', () => {
  it('QR: returns the first QR, fixes the device identity, stores an encrypted session; no QR in webhooks', async () => {
    const { id } = await newInstance(db);
    driver.onOpen = (o) => queueMicrotask(() => o.events.onConnection({ state: 'connecting', qr: 'QR-1' }));
    expect(await manager.requestPairing(id, 'qr')).toMatchObject({ method: 'qr', qr: 'QR-1' });
    const inst = await statusOf(id);
    expect(inst.status).toBe('PAIRING');
    expect(inst.deviceIdentity?.browser).toHaveLength(3);
    const [s] = await db.select().from(sessions).where(eq(sessions.instanceId, id));
    expect(s!.encryptedCreds).toMatch(/^v1\./);
    expect(s!.encryptedCreds).not.toContain('noiseKey');

    driver.emit(id, { state: 'connecting', qr: 'QR-2' });
    await tick();
    expect((await statusOf(id)).status).toBe('DISCONNECTED');
    expect(driver.calls.some((c) => c.op === 'end')).toBe(true);
    expect(JSON.stringify(await webhooksFor(id))).not.toContain('QR-');
  });

  it('code: asks WhatsApp for a pairing code for the given phone', async () => {
    const { id } = await newInstance(db);
    driver.onOpen = (o) => queueMicrotask(() => o.events.onConnection({ state: 'connecting', qr: 'QR' }));
    expect(await manager.requestPairing(id, 'code', '+5511987654321')).toMatchObject({ method: 'code', code: 'ABCD-1234' });
    expect(driver.calls.find((c) => c.op === 'pairingCode')!.args).toEqual(['5511987654321']);
  });

  it('a connected instance cannot be paired again', async () => {
    const { id } = await newInstance(db, { status: 'CONNECTED' });
    await expect(manager.requestPairing(id, 'qr')).rejects.toThrow(/CONNECTED/);
  });
});

let phoneSeq = 0;
async function pairedAndOpen() {
  const { id } = await newInstance(db);
  const own = `+55119000${String(phoneSeq++).padStart(5, '0')}`;
  driver.onOpen = (o) => queueMicrotask(() => o.events.onConnection({ state: 'connecting', qr: 'QR' }));
  await manager.requestPairing(id, 'qr');
  driver.emit(id, { state: 'open', ownPhone: own });
  await tick();
  return id;
}

describe('connection lifecycle (SPEC 3.4 / 3.6)', () => {
  it('open → CONNECTED with phone and connected_since, instance.updated webhook, worker started', async () => {
    const id = await pairedAndOpen();
    const inst = await statusOf(id);
    expect(inst.status).toBe('CONNECTED');
    expect(inst.phone).toMatch(/^\+55119000/);
    expect(inst.connectedSince).toBeInstanceOf(Date);
    expect(connected).toContain(id);
    expect((await webhooksFor(id)).at(-1)).toMatchObject({ type: 'instance.updated', data: { status: 'CONNECTED', healthStatus: 'ok' } });
  });

  it('transient drops reconnect with exponential backoff, then PAUSED after 10 tries', async () => {
    const id = await pairedAndOpen();
    driver.onOpen = () => {};
    for (let n = 1; n <= MAX_RECONNECTS; n++) {
      driver.emit(id, { state: 'close', close: { kind: 'transient', code: 408 } });
      await tick();
      expect(timers.at(-1)!.ms).toBe(backoffMs(n));
      timers.at(-1)!.fn();
      await tick();
    }
    expect(backoffMs(1)).toBe(1000);
    expect(backoffMs(10)).toBe(300_000);
    driver.emit(id, { state: 'close', close: { kind: 'transient', code: 408 } });
    await tick();
    expect((await statusOf(id)).status).toBe('PAUSED');
    expect(timers).toHaveLength(MAX_RECONNECTS);
  });

  it('logged out → BLOCKED_OR_LOGGED_OUT, session deleted, guard.event, no reconnect', async () => {
    const id = await pairedAndOpen();
    driver.emit(id, { state: 'close', close: { kind: 'logged_out', code: 401 } });
    await tick();
    expect((await statusOf(id)).status).toBe('BLOCKED_OR_LOGGED_OUT');
    expect(await db.select().from(sessions).where(eq(sessions.instanceId, id))).toEqual([]);
    const ev = await db.select().from(healthEvents).where(eq(healthEvents.instanceId, id));
    expect(ev.map((e) => [e.signal, e.actionTaken])).toEqual([['auth_error', 'pause_instance']]);
    expect((await webhooksFor(id)).some((e) => e.type === 'guard.event')).toBe(true);
    expect(timers).toEqual([]);
    await expect(manager.resume(id)).rejects.toThrow(/paired again/);
  });

  it('unexpected disconnect → PAUSED + alert, no automatic reconnect', async () => {
    const id = await pairedAndOpen();
    driver.emit(id, { state: 'close', close: { kind: 'unexpected', code: 440 } });
    await tick();
    expect((await statusOf(id)).status).toBe('PAUSED');
    expect(timers).toEqual([]);
    await expect(manager.connect(id)).rejects.toThrow(/PAUSED/);
  });

  it('inbound: normalized messages go on, groups and own messages are dropped', async () => {
    const id = await pairedAndOpen();
    driver.receive(id, [
      { key: { id: 'A', remoteJid: '5511987654321@s.whatsapp.net' }, messageTimestamp: 1766000000, message: { conversation: 'oi' } },
      { key: { id: 'B', remoteJid: '1203@g.us' }, message: { conversation: 'grupo' } },
      { key: { id: 'C', remoteJid: '5511987654321@s.whatsapp.net', fromMe: true }, message: { conversation: 'eu' } },
    ]);
    await tick();
    expect(inbound.map((n) => n.message.messageId)).toEqual(['A']);
  });
});
