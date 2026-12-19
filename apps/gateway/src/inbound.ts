/**
 * InboundNormalizer output → chat state + `message.received` webhook (deduped by
 * WhatsApp message id). Opt-out keywords block the phone at once (SPEC 3.1.4).
 */
import type { NormalizedInbound, StatusUpdate } from '@iabio/whatsapp-provider';
import { and, eq, inArray } from 'drizzle-orm';
import { isOptOutMessage } from './core/index.js';
import type { Database } from './db/client.js';
import { chats, optOuts, outboundMessages } from './db/schema.js';
import { emit } from './events.js';

export async function handleInbound(db: Database, tenantId: string, n: NormalizedInbound): Promise<void> {
  const m = n.message;
  await db.transaction(async (tx) => {
    const fresh = await emit(tx, tenantId, 'message.received', m, `in:${m.instanceId}:${m.messageId}`);
    if (!fresh) return; // already seen (WhatsApp redelivery)
    const at = new Date(m.timestamp);
    await tx
      .insert(chats)
      .values({ tenantId, instanceId: m.instanceId, phoneE164: m.fromPhone, replyJid: n.replyJid, lastInboundAt: at, lastInboundKey: n.key })
      .onConflictDoUpdate({
        target: [chats.instanceId, chats.phoneE164],
        set: { replyJid: n.replyJid, lastInboundAt: at, lastInboundKey: n.key, updatedAt: new Date() },
      });
    if (isOptOutMessage(m.text)) {
      const added = await tx
        .insert(optOuts)
        .values({ tenantId, phoneE164: m.fromPhone, source: 'keyword', instanceId: m.instanceId })
        .onConflictDoNothing()
        .returning({ id: optOuts.id });
      if (added.length) await emit(tx, tenantId, 'contact.opted_out', { instanceId: m.instanceId, phone: m.fromPhone, source: 'keyword' });
    }
  });
}

const RANK = { queued: 0, sent: 1, delivered: 2, read: 3 } as const;

/** Delivery/read receipts → `message.status` (never downgrades a status). */
export async function handleReceipts(db: Database, instanceId: string, updates: StatusUpdate[]): Promise<void> {
  for (const u of updates) {
    await db.transaction(async (tx) => {
      const [row] = await tx
        .select()
        .from(outboundMessages)
        .where(and(eq(outboundMessages.instanceId, instanceId), eq(outboundMessages.waMessageId, u.waMessageId), inArray(outboundMessages.status, ['sent', 'delivered'])));
      if (!row || RANK[u.status] <= RANK[row.status as keyof typeof RANK]) return;
      await tx.update(outboundMessages).set({ status: u.status, updatedAt: new Date() }).where(eq(outboundMessages.id, row.id));
      await emit(
        tx,
        row.tenantId,
        'message.status',
        { crmMessageId: row.crmMessageId, instanceId, status: u.status, waMessageId: u.waMessageId },
        `st:${row.id}:${u.status}`,
      );
    });
  }
}
