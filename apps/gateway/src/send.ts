/**
 * Admission of POST /v1/messages: permanent rule violations are refused with
 * 409 + reason; accepted messages are stored (idempotent by crmMessageId) and
 * queued. Rate/time limits that pass with time are enforced by the worker.
 */
import { randomUUID } from 'node:crypto';
import type { SendMessageAccepted, SendMessageRejected, SendMessageRequest } from '@iabio/gateway-contract';
import { and, eq, gt, inArray, isNotNull } from 'drizzle-orm';
import { MAX_FOLLOWUP_ATTEMPTS, canStartNewConversation, isWithinAllowedHours, nextAllowedTime, pickInstanceForNewLead } from './core/index.js';
import type { Database } from './db/client.js';
import { chats, instances, optOuts, outboundMessages } from './db/schema.js';
import { LINK, SHORTENERS, isProactive, type OutboundJob } from './outbound.js';
import { newConversationsToday, rampOf } from './views.js';

export const FOLLOWUP_WINDOW_MS = 72 * 3_600_000;

export type AdmitResult = { ok: true; body: SendMessageAccepted } | { ok: false; status: 404 | 409; body: SendMessageRejected | { error: string } };

const reject = (reason: SendMessageRejected['reason'], retryAt?: Date): AdmitResult => ({
  ok: false,
  status: 409,
  body: { error: 'rejected', reason, ...(retryAt ? { retryAt: retryAt.toISOString() } : {}) },
});

export async function admitMessage(db: Database, req: SendMessageRequest, enqueue: (job: OutboundJob) => Promise<void>, now = new Date()): Promise<AdmitResult> {
  const [dup] = await db
    .select()
    .from(outboundMessages)
    .where(and(eq(outboundMessages.tenantId, req.tenantId), eq(outboundMessages.crmMessageId, req.crmMessageId)));
  if (dup) return { ok: true, body: { jobId: dup.id, instanceId: dup.instanceId } };

  if (req.media || req.text === undefined) return reject('media_not_supported');
  const text = req.text;
  if (req.contact.optedOut) return reject('opted_out');
  const [blocked] = await db.select({ id: optOuts.id }).from(optOuts).where(and(eq(optOuts.tenantId, req.tenantId), eq(optOuts.phoneE164, req.toPhone)));
  if (blocked) return reject('opted_out');
  if (SHORTENERS.test(text)) return reject('url_shortener');

  // Choose the number: explicit, else the one this lead already talks to, else 60% routing.
  const tenantInstances = await db.select().from(instances).where(eq(instances.tenantId, req.tenantId));
  const leadChats = await db.select().from(chats).where(and(eq(chats.tenantId, req.tenantId), eq(chats.phoneE164, req.toPhone)));
  let inst = req.instanceId ? tenantInstances.find((i) => i.id === req.instanceId) : undefined;
  if (req.instanceId && !inst) return { ok: false, status: 404, body: { error: 'instance not found' } };
  if (!inst) {
    const usable = (id: string) => tenantInstances.find((i) => i.id === id && i.status !== 'PAUSED' && i.status !== 'BLOCKED_OR_LOGGED_OUT');
    const sticky = [...leadChats].sort((a, b) => (b.lastInboundAt?.getTime() ?? 0) - (a.lastInboundAt?.getTime() ?? 0)).map((c) => usable(c.instanceId)).find(Boolean);
    if (sticky) inst = sticky;
    else {
      const candidates = [];
      for (const i of tenantInstances.filter((x) => x.status === 'CONNECTED' && !(x.sendingPausedUntil && x.sendingPausedUntil > now))) {
        candidates.push({ id: i.id, row: i, limits: await rampOf(db, i, now), newConversationsToday: newConversationsToday(i, now) });
      }
      const picked = pickInstanceForNewLead(candidates);
      if (!picked) return reject(tenantInstances.some((i) => i.status === 'CONNECTED') ? 'ramp_full' : 'instance_unavailable');
      inst = picked.row;
    }
  }
  if (inst.status === 'PAUSED' || inst.status === 'BLOCKED_OR_LOGGED_OUT') return reject('instance_paused');

  const chat = leadChats.find((c) => c.instanceId === inst.id);
  const hasReplied = req.contact.hasReplied || leadChats.some((c) => c.lastInboundAt);
  if (req.kind === 'followup') {
    if (!hasReplied || inst.followupsPaused) return reject('followup_not_allowed');
    const recent = await db
      .select({ id: outboundMessages.id })
      .from(outboundMessages)
      .where(
        and(
          eq(outboundMessages.tenantId, req.tenantId),
          eq(outboundMessages.toPhone, req.toPhone),
          eq(outboundMessages.kind, 'followup'),
          inArray(outboundMessages.status, ['queued', 'sent', 'delivered', 'read']),
          gt(outboundMessages.createdAt, new Date(now.getTime() - FOLLOWUP_WINDOW_MS)),
        ),
      );
    if (recent.length >= MAX_FOLLOWUP_ATTEMPTS) return reject('followup_limit');
  } else if (!hasReplied && !(inst.allowColdOutbound && req.contact.consentContact)) {
    return reject('cold_outbound');
  }
  if (isProactive(req.kind, chat?.lastInboundAt ?? null, now) && !isWithinAllowedHours(now, inst.timezone)) {
    return reject('outside_hours', nextAllowedTime(now, inst.timezone));
  }

  const [sentBefore] = await db
    .select({ id: outboundMessages.id })
    .from(outboundMessages)
    .where(and(eq(outboundMessages.instanceId, inst.id), eq(outboundMessages.toPhone, req.toPhone), isNotNull(outboundMessages.sentAt)))
    .limit(1);
  const newConversation = !sentBefore;
  if (newConversation && LINK.test(text)) return reject('link_in_first_reply');
  // Daily ceiling of a connected number (a disconnected one just waits in the queue).
  if (newConversation && inst.connectedSince && !canStartNewConversation(newConversationsToday(inst, now), await rampOf(db, inst, now))) {
    return reject('ramp_full');
  }

  const id = randomUUID();
  const inserted = await db
    .insert(outboundMessages)
    .values({ id, tenantId: req.tenantId, instanceId: inst.id, crmMessageId: req.crmMessageId, toPhone: req.toPhone, kind: req.kind, newConversation })
    .onConflictDoNothing()
    .returning({ id: outboundMessages.id });
  if (!inserted.length) return admitMessage(db, req, enqueue, now); // concurrent duplicate
  const job: OutboundJob = {
    outboundId: id,
    tenantId: req.tenantId,
    instanceId: inst.id,
    toPhone: req.toPhone,
    text,
    kind: req.kind,
    crmMessageId: req.crmMessageId,
    ...(req.replyToMessageId ? { replyToMessageId: req.replyToMessageId } : {}),
  };
  try {
    await enqueue(job);
  } catch (err) {
    // Without a job the row would make a retry look accepted forever.
    await db.delete(outboundMessages).where(eq(outboundMessages.id, id));
    throw err;
  }
  return { ok: true, body: { jobId: id, instanceId: inst.id } };
}
