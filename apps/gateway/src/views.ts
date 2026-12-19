/** Instance as the CRM sees it (contract `instanceSchema`). */
import type { HealthStatus, Instance } from '@iabio/gateway-contract';
import { and, count, eq, gt, inArray } from 'drizzle-orm';
import { DEFAULT_RAMP, getLocalParts, getRampLimits } from './core/index.js';
import type { DbOrTx } from './db/client.js';
import { chats, healthEvents, instances, outboundMessages } from './db/schema.js';

type InstanceRow = typeof instances.$inferSelect;

export const ALERT_LOOKBACK_MS = 30 * 86_400_000;

export const localDate = (now: Date, tz: string) => {
  const p = getLocalParts(now, tz);
  return `${p.year}-${String(p.month).padStart(2, '0')}-${String(p.day).padStart(2, '0')}`;
};

export const newConversationsToday = (i: InstanceRow, now = new Date()) =>
  i.dailyNewConvoDate === localDate(now, i.timezone) ? i.dailyNewConvoCount : 0;

export function healthStatusOf(i: InstanceRow, now = new Date()): HealthStatus {
  if (i.status === 'BLOCKED_OR_LOGGED_OUT') return 'blocked';
  if (i.status === 'PAUSED') return 'paused';
  if (i.sendingPausedUntil && i.sendingPausedUntil > now) return 'sending_paused';
  if (i.followupsPaused) return 'followups_paused';
  if (i.throttleFactor < 1) return 'throttled';
  return 'ok';
}

export async function hasRecentAlerts(db: DbOrTx, instanceId: string, now = new Date()): Promise<boolean> {
  const [row] = await db
    .select({ id: healthEvents.id })
    .from(healthEvents)
    .where(and(eq(healthEvents.instanceId, instanceId), gt(healthEvents.createdAt, new Date(now.getTime() - ALERT_LOOKBACK_MS))))
    .limit(1);
  return !!row;
}

export async function rampOf(db: DbOrTx, i: InstanceRow, now = new Date()) {
  return getRampLimits(
    { connectedSince: i.connectedSince, now, throttleFactor: i.throttleFactor, hasRecentAlerts: await hasRecentAlerts(db, i.id, now) },
    DEFAULT_RAMP,
  );
}

export async function instanceView(db: DbOrTx, i: InstanceRow, now = new Date()): Promise<Instance> {
  const since = new Date(now.getTime() - 86_400_000);
  const limits = await rampOf(db, i, now);
  const byStatus = await db
    .select({ status: outboundMessages.status, n: count() })
    .from(outboundMessages)
    .where(and(eq(outboundMessages.instanceId, i.id), gt(outboundMessages.createdAt, since), inArray(outboundMessages.status, ['sent', 'delivered', 'read', 'failed', 'blocked'])))
    .groupBy(outboundMessages.status);
  const n = (s: string[]) => byStatus.filter((r) => s.includes(r.status)).reduce((a, r) => a + Number(r.n), 0);
  const [inbound] = await db.select({ n: count() }).from(chats).where(and(eq(chats.instanceId, i.id), gt(chats.lastInboundAt, since)));
  return {
    id: i.id,
    tenantId: i.tenantId,
    label: i.label,
    phone: i.phone,
    status: i.status,
    healthStatus: healthStatusOf(i, now),
    connectedSince: i.connectedSince?.toISOString() ?? null,
    ramp: {
      tier: limits.tierIndex,
      daysConnected: limits.daysConnected,
      maxNewConversationsPerDay: limits.maxNewConversationsPerDay,
      maxMessagesPerMinute: limits.maxMessagesPerMinute,
      newConversationsToday: newConversationsToday(i, now),
      routingThreshold: DEFAULT_RAMP.routingThreshold,
    },
    counters24h: { sent: n(['sent', 'delivered', 'read']), failed: n(['failed']), blocked: n(['blocked']), inbound: Number(inbound?.n ?? 0) },
    signals: { throttleFactor: i.throttleFactor, followupsPaused: i.followupsPaused, sendingPausedUntil: i.sendingPausedUntil?.toISOString() ?? null },
    updatedAt: i.updatedAt.toISOString(),
  };
}
