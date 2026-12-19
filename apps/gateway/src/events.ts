/**
 * Webhooks to the CRM through an outbox (`webhook_events`): written in the same
 * transaction as the fact, delivered with retries, signed with HMAC. `eventId`
 * (= row id) is stable across retries so the CRM dedupes on it.
 */
import { randomUUID } from 'node:crypto';
import { SIGNATURE_HEADER, signWebhook, type HealthAction, type HealthSignal, type WebhookData, type WebhookEventType } from '@iabio/gateway-contract';
import { and, asc, eq, lt, lte } from 'drizzle-orm';
import type { DbOrTx, Database } from './db/client.js';
import { healthEvents, webhookEvents } from './db/schema.js';

export const MAX_WEBHOOK_ATTEMPTS = 20;
export const webhookBackoffMs = (attempts: number) => Math.min(3_600_000, 1_000 * 2 ** attempts);
/** Delivered events carry phone numbers/text: kept only 24 h (LGPD). */
export const DELIVERED_RETENTION_MS = 24 * 3_600_000;

/** Queues a webhook. Returns false when the dedupe key was already used. */
export async function emit<T extends WebhookEventType>(
  db: DbOrTx,
  tenantId: string,
  type: T,
  data: WebhookData<T>,
  dedupeKey?: string,
): Promise<boolean> {
  const id = randomUUID();
  const payload = { eventId: id, type, tenantId, occurredAt: new Date().toISOString(), data };
  const rows = await db
    .insert(webhookEvents)
    .values({ id, tenantId, type, payload, dedupeKey: dedupeKey ?? null })
    .onConflictDoNothing()
    .returning({ id: webhookEvents.id });
  return rows.length > 0;
}

/** Number Guard action: health event + `guard.event` webhook (SPEC 3.6). */
export async function recordHealth(
  db: DbOrTx,
  e: { tenantId: string; instanceId: string; signal: HealthSignal; action: HealthAction; value?: number; threshold?: number; details?: Record<string, unknown> },
): Promise<void> {
  await db.insert(healthEvents).values({
    tenantId: e.tenantId,
    instanceId: e.instanceId,
    signal: e.signal,
    actionTaken: e.action,
    value: e.value ?? null,
    threshold: e.threshold ?? null,
    details: e.details ?? null,
  });
  await emit(db, e.tenantId, 'guard.event', {
    instanceId: e.instanceId,
    signal: e.signal,
    action: e.action,
    value: e.value ?? null,
    threshold: e.threshold ?? null,
  });
}

export interface DispatchOptions {
  url: string;
  secret: string;
  fetch?: typeof fetch;
  now?: () => Date;
  limit?: number;
}

/** Sends due events once. Single dispatcher per database (one gateway process). */
export async function dispatchWebhooks(db: Database, o: DispatchOptions): Promise<{ delivered: number; failed: number }> {
  const doFetch = o.fetch ?? fetch;
  const now = (o.now ?? (() => new Date()))();
  const due = await db
    .select()
    .from(webhookEvents)
    .where(and(eq(webhookEvents.status, 'pending'), lte(webhookEvents.nextAttemptAt, now)))
    .orderBy(asc(webhookEvents.createdAt))
    .limit(o.limit ?? 50);
  let delivered = 0;
  let failed = 0;
  for (const ev of due) {
    const body = JSON.stringify(ev.payload);
    let error: string | null = null;
    try {
      const res = await doFetch(o.url, {
        method: 'POST',
        headers: { 'content-type': 'application/json', [SIGNATURE_HEADER]: signWebhook(body, o.secret, now) },
        body,
        signal: AbortSignal.timeout(10_000),
      });
      if (!res.ok) error = `HTTP ${res.status}`;
    } catch (err) {
      error = err instanceof Error ? err.message : 'network error';
    }
    if (!error) {
      delivered++;
      await db.update(webhookEvents).set({ status: 'delivered', deliveredAt: now, attempts: ev.attempts + 1, lastError: null, updatedAt: now }).where(eq(webhookEvents.id, ev.id));
      continue;
    }
    failed++;
    const attempts = ev.attempts + 1;
    await db
      .update(webhookEvents)
      .set({
        attempts,
        lastError: error.slice(0, 200),
        status: attempts >= MAX_WEBHOOK_ATTEMPTS ? 'failed' : 'pending',
        nextAttemptAt: new Date(now.getTime() + webhookBackoffMs(attempts)),
        updatedAt: now,
      })
      .where(eq(webhookEvents.id, ev.id));
  }
  return { delivered, failed };
}

export async function purgeDeliveredWebhooks(db: Database, now = new Date()): Promise<void> {
  await db
    .delete(webhookEvents)
    .where(and(eq(webhookEvents.status, 'delivered'), lt(webhookEvents.deliveredAt, new Date(now.getTime() - DELIVERED_RETENTION_MS))));
}
