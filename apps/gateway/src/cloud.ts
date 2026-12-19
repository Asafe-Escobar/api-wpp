/**
 * WHATSAPP_PROVIDER=cloud (TEST ONLY; the product runs on Baileys): a single instance per config (the Cloud API number),
 * always CONNECTED unless paused; no pairing or QR. Same rules and contract as
 * Baileys (Meta's 24 h window is not enforced here: Graph refuses, the message fails). Inbound arrives on
 * POST /webhook and goes through the same path as Baileys (dedupe, opt-out,
 * `message.received`); statuses become `message.status`.
 */
import { createHash } from 'node:crypto';
import type { InstanceStatus } from '@iabio/gateway-contract';
import { parseCloudWebhook, type DriverSocket } from '@iabio/whatsapp-provider';
import { and, eq, inArray } from 'drizzle-orm';
import type { Logger } from './core/index.js';
import type { Database } from './db/client.js';
import { instances, outboundMessages } from './db/schema.js';
import { emit } from './events.js';
import { handleInbound, handleReceipts } from './inbound.js';
import { ConflictError } from './instance-manager.js';
import { healthStatusOf } from './views.js';

/** Stable instance id for a phone_number_id (same id across restarts). */
export function cloudInstanceId(phoneNumberId: string): string {
  const h = createHash('sha256').update(`whatsapp-cloud:${phoneNumberId}`).digest('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-5${h.slice(13, 16)}-8${h.slice(17, 20)}-${h.slice(20, 32)}`;
}

export interface CloudSetup {
  tenantId: string;
  phoneNumberId: string;
}

export class CloudInstanceManager {
  readonly instanceId: string;

  constructor(
    private readonly db: Database,
    private readonly sock: DriverSocket,
    readonly setup: CloudSetup,
  ) {
    this.instanceId = cloudInstanceId(setup.phoneNumberId);
  }

  /** Creates the instance on first start; CONNECTED unless an admin paused it. */
  async init(now = new Date()): Promise<void> {
    await this.db.insert(instances).values({ id: this.instanceId, tenantId: this.setup.tenantId, label: 'cloud' }).onConflictDoNothing();
    const [i] = await this.db.select().from(instances).where(eq(instances.id, this.instanceId));
    if (i!.status !== 'CONNECTED' && i!.status !== 'PAUSED') await this.setStatus(this.instanceId, 'CONNECTED', now);
  }

  socket(instanceId: string): DriverSocket | undefined {
    return instanceId === this.instanceId ? this.sock : undefined;
  }

  async requestPairing(): Promise<never> {
    throw new ConflictError('pairing is not supported with the Cloud API');
  }

  async pause(instanceId: string): Promise<void> {
    await this.setStatus(instanceId, 'PAUSED');
  }

  async resume(instanceId: string): Promise<void> {
    await this.setStatus(instanceId, 'CONNECTED');
  }

  private async setStatus(instanceId: string, status: InstanceStatus, now = new Date()): Promise<void> {
    const [i] = await this.db.select().from(instances).where(eq(instances.id, instanceId));
    if (!i) return;
    const [u] = await this.db
      .update(instances)
      .set({ status, updatedAt: now, ...(status === 'CONNECTED' && !i.connectedSince ? { connectedSince: now } : {}) })
      .where(eq(instances.id, instanceId))
      .returning();
    await emit(this.db, u!.tenantId, 'instance.updated', { instanceId, status, healthStatus: healthStatusOf(u!), label: u!.label, phone: u!.phone });
  }
}

const preview = (t?: string) => (t && t.length > 20 ? `${t.slice(0, 20)}…` : t);

/** Processes one Meta webhook payload (called after the 200 went out). */
export async function handleCloudWebhook(db: Database, m: Pick<CloudInstanceManager, 'instanceId' | 'setup'>, payload: unknown, log: Logger): Promise<void> {
  const { inbound, statuses } = parseCloudWebhook(payload, m.setup.phoneNumberId, m.instanceId);
  for (const n of inbound) {
    log.info({ messageId: n.message.messageId, type: n.message.type, from: `…${n.message.fromPhone.slice(-4)}`, textPreview: preview(n.message.text), textLength: n.message.text?.length ?? 0 }, 'cloud inbound');
    await handleInbound(db, m.setup.tenantId, n);
  }
  const receipts = statuses.filter((s) => s.status === 'delivered' || s.status === 'read');
  if (receipts.length) await handleReceipts(db, m.instanceId, receipts.map((s) => ({ waMessageId: s.waMessageId, status: s.status as 'delivered' | 'read' })));
  for (const s of statuses.filter((x) => x.status === 'failed')) {
    log.warn({ waMessageId: s.waMessageId, code: s.error?.code, title: s.error?.title }, 'cloud message failed');
    await db.transaction(async (tx) => {
      const [row] = await tx
        .update(outboundMessages)
        .set({ status: 'failed', reason: `meta_${s.error?.code ?? 'error'}`, updatedAt: new Date() })
        .where(and(eq(outboundMessages.instanceId, m.instanceId), eq(outboundMessages.waMessageId, s.waMessageId), inArray(outboundMessages.status, ['sent', 'delivered'])))
        .returning();
      if (row) {
        await emit(tx, row.tenantId, 'message.status', { crmMessageId: row.crmMessageId, instanceId: m.instanceId, status: 'failed', waMessageId: s.waMessageId, reason: row.reason! }, `st:${row.id}:failed`);
      }
    });
  }
}
