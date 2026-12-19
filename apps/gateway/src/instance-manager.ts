/**
 * InstanceManager (SPEC 5.2, 3.4, 3.6): one socket per instance.
 * - transient close → reconnect with exponential backoff (1 s → 5 min, max 10 tries), then PAUSED
 * - logged out / 401 / 403 → BLOCKED_OR_LOGGED_OUT, session dropped, never reconnect
 * - any other unexpected close → PAUSED + alert, no automatic reconnect
 * - pairing only by an explicit admin call; a QR is shown once, never in a loop
 */
import type { InstanceStatus, PairingPayload } from '@iabio/gateway-contract';
import {
  normalizeInbound,
  type BrowserIdentity,
  type ConnectionUpdate,
  type DriverSocket,
  type NormalizedInbound,
  type StatusUpdate,
  type WhatsAppDriver,
} from '@iabio/whatsapp-provider';
import { and, eq } from 'drizzle-orm';
import type { EncryptionKey, Logger } from './core/index.js';
import type { Database } from './db/client.js';
import { instances, sessions } from './db/schema.js';
import { emit, recordHealth } from './events.js';
import { deleteSession, pgAuthKV } from './session-store.js';
import { healthStatusOf } from './views.js';

export const BACKOFF_BASE_MS = 1_000;
export const BACKOFF_MAX_MS = 300_000;
export const MAX_RECONNECTS = 10;
const PAIRING_TIMEOUT_MS = 30_000;
const QR_TTL_MS = 20_000;
const CODE_TTL_MS = 60_000;

export const backoffMs = (attempt: number): number => Math.min(BACKOFF_MAX_MS, BACKOFF_BASE_MS * 2 ** (attempt - 1));

export class ConflictError extends Error {
  readonly statusCode = 409;
}

export interface InstanceManagerDeps {
  db: Database;
  driver: WhatsAppDriver;
  sessionKeys: EncryptionKey[];
  log: Logger;
  onInbound(tenantId: string, msg: NormalizedInbound): Promise<void>;
  onStatus(instanceId: string, updates: StatusUpdate[]): Promise<void>;
  /** Instance reached CONNECTED (start its outbound worker). */
  onConnected?(instanceId: string): void;
  setTimer?: (fn: () => void, ms: number) => unknown;
}

interface Pairing {
  method: 'qr' | 'code';
  phoneDigits?: string;
  qrSeen: number;
  resolve(p: PairingPayload): void;
  reject(e: Error): void;
}

interface Entry {
  tenantId: string;
  socket?: DriverSocket;
  /** Resolves with the socket: events can arrive before open() returns. */
  ready?: Promise<DriverSocket>;
  attempts: number;
  pairing?: Pairing;
}

export class InstanceManager {
  private readonly entries = new Map<string, Entry>();
  private readonly setTimer: (fn: () => void, ms: number) => unknown;

  constructor(private readonly deps: InstanceManagerDeps) {
    this.setTimer = deps.setTimer ?? ((fn, ms) => setTimeout(fn, ms).unref());
  }

  socket(instanceId: string): DriverSocket | undefined {
    return this.entries.get(instanceId)?.socket;
  }

  private async load(instanceId: string) {
    const [inst] = await this.deps.db.select().from(instances).where(eq(instances.id, instanceId));
    if (!inst) throw new Error(`instance ${instanceId} not found`);
    return inst;
  }

  /** Reconnects instances that were CONNECTED when the gateway stopped. */
  async restoreAll(): Promise<void> {
    const rows = await this.deps.db.select({ id: instances.id }).from(instances).where(eq(instances.status, 'CONNECTED'));
    for (const r of rows) await this.connect(r.id).catch((err) => this.deps.log.error({ err, instanceId: r.id }, 'restore failed'));
  }

  async connect(instanceId: string): Promise<void> {
    const inst = await this.load(instanceId);
    if (inst.status === 'BLOCKED_OR_LOGGED_OUT' || inst.status === 'PAUSED') throw new ConflictError(`instance is ${inst.status}`);
    // Only reconnect an already paired instance; pairing is a separate, manual step.
    const [session] = await this.deps.db
      .select({ id: sessions.id })
      .from(sessions)
      .where(and(eq(sessions.tenantId, inst.tenantId), eq(sessions.instanceId, inst.id)));
    if (!session) throw new ConflictError('instance is not paired');
    if (!inst.deviceIdentity?.browser) throw new ConflictError('instance has no device identity');
    await this.open(inst.id, inst.tenantId, inst.deviceIdentity.browser);
  }

  private async open(instanceId: string, tenantId: string, browser: BrowserIdentity, pairing?: Pairing): Promise<void> {
    const prev = this.entries.get(instanceId);
    const entry: Entry = { tenantId, attempts: prev?.attempts ?? 0, ...(pairing ? { pairing } : {}) };
    this.entries.set(instanceId, entry);
    entry.ready = this.deps.driver.open({
      instanceId,
      browser,
      auth: pgAuthKV(this.deps.db, this.deps.sessionKeys, tenantId, instanceId),
      events: {
        onConnection: (u) => void this.handleConnection(instanceId, u).catch((err) => this.deps.log.error({ err, instanceId }, 'connection update failed')),
        onMessages: (raw) => void this.handleMessages(instanceId, raw),
        onStatus: (ups) => void this.deps.onStatus(instanceId, ups).catch((err) => this.deps.log.error({ err, instanceId }, 'receipt failed')),
      },
    });
    entry.socket = await entry.ready;
  }

  private async handleMessages(instanceId: string, raw: unknown[]): Promise<void> {
    const e = this.entries.get(instanceId);
    if (!e) return;
    for (const r of raw) {
      const n = normalizeInbound(instanceId, r);
      if (!n) continue;
      await this.deps.onInbound(e.tenantId, n).catch((err) => this.deps.log.error({ err, instanceId }, 'inbound failed'));
    }
  }

  private async handleConnection(instanceId: string, u: ConnectionUpdate): Promise<void> {
    const e = this.entries.get(instanceId);
    if (!e) return;
    if (u.qr && e.pairing) {
      const p = e.pairing;
      p.qrSeen += 1;
      if (p.qrSeen > 1) {
        // QR expired without a scan: stop, never loop (SPEC 3.4).
        e.pairing = undefined;
        await (e.socket ?? (await e.ready))?.end();
        await this.setStatus(instanceId, 'DISCONNECTED');
        return;
      }
      if (p.method === 'qr') {
        p.resolve({ method: 'qr', qr: u.qr, expiresAt: new Date(Date.now() + QR_TTL_MS).toISOString() });
      } else {
        const sock = e.socket ?? (await e.ready!);
        const code = await sock.requestPairingCode(p.phoneDigits!);
        p.resolve({ method: 'code', code, expiresAt: new Date(Date.now() + CODE_TTL_MS).toISOString() });
      }
      return;
    }
    if (u.state === 'open') {
      e.attempts = 0;
      e.pairing = undefined;
      const inst = await this.load(instanceId);
      await this.deps.db
        .update(instances)
        .set({ status: 'CONNECTED', ...(u.ownPhone ? { phone: u.ownPhone } : {}), connectedSince: inst.connectedSince ?? new Date(), updatedAt: new Date() })
        .where(eq(instances.id, instanceId));
      await this.publish(instanceId);
      this.deps.onConnected?.(instanceId);
      return;
    }
    if (u.state !== 'close' || !u.close) return;
    e.socket = undefined;
    const kind = u.close.kind;
    if (e.pairing && kind !== 'transient') {
      e.pairing.reject(new Error(`pairing closed: ${u.close.code ?? kind}`));
      e.pairing = undefined;
      if (kind !== 'logged_out') return this.setStatus(instanceId, 'DISCONNECTED');
    }
    if (kind === 'local') return;
    if (kind === 'logged_out') {
      await deleteSession(this.deps.db, e.tenantId, instanceId);
      await recordHealth(this.deps.db, { tenantId: e.tenantId, instanceId, signal: 'auth_error', action: 'pause_instance', details: { code: u.close.code } });
      return this.setStatus(instanceId, 'BLOCKED_OR_LOGGED_OUT');
    }
    if (kind === 'unexpected') {
      await recordHealth(this.deps.db, { tenantId: e.tenantId, instanceId, signal: 'unexpected_disconnect', action: 'pause_instance', details: { code: u.close.code } });
      return this.setStatus(instanceId, 'PAUSED');
    }
    e.attempts += 1;
    if (e.attempts > MAX_RECONNECTS) {
      await recordHealth(this.deps.db, {
        tenantId: e.tenantId,
        instanceId,
        signal: 'unexpected_disconnect',
        action: 'pause_instance',
        details: { reason: 'max reconnect attempts', code: u.close.code },
      });
      return this.setStatus(instanceId, 'PAUSED');
    }
    await this.setStatus(instanceId, 'DISCONNECTED');
    this.setTimer(() => {
      void this.connect(instanceId).catch((err) => this.deps.log.warn({ err, instanceId }, 'reconnect failed'));
    }, backoffMs(e.attempts));
  }

  /** Manual pairing (admin route only). Resolves with the QR or the pairing code. */
  async requestPairing(instanceId: string, method: 'qr' | 'code', phone?: string): Promise<PairingPayload> {
    const inst = await this.load(instanceId);
    if (inst.status === 'CONNECTED' || inst.status === 'PAIRING') throw new ConflictError(`instance is ${inst.status}`);
    if (method === 'code' && !phone) throw new ConflictError('phone is required for a pairing code');
    let browser = inst.deviceIdentity?.browser;
    if (!browser) {
      // Identity is created once and never changes after pairing (SPEC 3.4).
      browser = this.deps.driver.newBrowserIdentity();
      await this.deps.db.update(instances).set({ deviceIdentity: { browser } }).where(eq(instances.id, instanceId));
    }
    if (inst.status === 'BLOCKED_OR_LOGGED_OUT') await deleteSession(this.deps.db, inst.tenantId, instanceId);
    await this.setStatus(instanceId, 'PAIRING');
    return new Promise<PairingPayload>((resolve, reject) => {
      const pairing: Pairing = { method, qrSeen: 0, resolve, reject, ...(phone ? { phoneDigits: phone.replace(/\D/g, '') } : {}) };
      setTimeout(() => reject(new Error('pairing timed out')), PAIRING_TIMEOUT_MS).unref();
      this.open(instanceId, inst.tenantId, browser, pairing).catch(reject);
    });
  }

  async pause(instanceId: string): Promise<void> {
    await this.entries.get(instanceId)?.socket?.end();
    await this.setStatus(instanceId, 'PAUSED');
  }

  /** PAUSED → reconnect. A logged-out/blocked number must be paired again instead. */
  async resume(instanceId: string): Promise<void> {
    const inst = await this.load(instanceId);
    if (inst.status === 'BLOCKED_OR_LOGGED_OUT') throw new ConflictError('instance must be paired again');
    const e = this.entries.get(instanceId);
    if (e) e.attempts = 0;
    await this.setStatus(instanceId, 'DISCONNECTED');
    await this.connect(instanceId);
  }

  async disconnect(instanceId: string): Promise<void> {
    await this.entries.get(instanceId)?.socket?.end();
    await this.setStatus(instanceId, 'DISCONNECTED');
  }

  async getStatus(instanceId: string): Promise<InstanceStatus> {
    return (await this.load(instanceId)).status;
  }

  private async setStatus(instanceId: string, status: InstanceStatus): Promise<void> {
    await this.deps.db.update(instances).set({ status, updatedAt: new Date() }).where(eq(instances.id, instanceId));
    await this.publish(instanceId);
  }

  /** `instance.updated` webhook (never carries the QR: it only goes to the admin route). */
  private async publish(instanceId: string): Promise<void> {
    const i = await this.load(instanceId);
    await emit(this.deps.db, i.tenantId, 'instance.updated', {
      instanceId: i.id,
      status: i.status,
      healthStatus: healthStatusOf(i),
      label: i.label,
      phone: i.phone,
    });
  }
}
