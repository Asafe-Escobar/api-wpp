/**
 * NumberGuard (SPEC 3.6), hourly per instance. Disconnect/auth errors are
 * handled by the InstanceManager; ramp overflow by the worker (message stays queued).
 */
import type { HealthAction, HealthSignal } from '@iabio/gateway-contract';
import { eq, sql } from 'drizzle-orm';
import { rowsOf, type Database } from './db/client.js';
import { instances } from './db/schema.js';
import { recordHealth } from './events.js';

export const UNANSWERED_LIMIT = 0.3;
export const OPTOUT_LIMIT = 0.02;
export const FAILURE_FACTOR = 3;
/** Below this many conversations the unanswered rate is noise. */
export const MIN_SAMPLE = 10;
/** Failures needed to act when the 7-day average is ~0. */
export const MIN_FAILURES = 3;

export interface GuardStats {
  /** Chats we sent to in the last 24 h... */
  outboundConversations: number;
  /** ...where the lead did not write after our last message. */
  unansweredConversations: number;
  /** Chats with any activity in the last 24 h. */
  activeConversations: number;
  /** Of those, phones that opted out in the last 24 h. */
  optOuts: number;
  failures24h: number;
  /** Average failures per day over the previous 7 days. */
  failuresDailyAvg7d: number;
}

export interface GuardAction {
  signal: HealthSignal;
  action: HealthAction;
  value: number;
  threshold: number;
}

export function evaluateGuard(s: GuardStats): GuardAction[] {
  const out: GuardAction[] = [];
  if (s.outboundConversations >= MIN_SAMPLE) {
    const rate = s.unansweredConversations / s.outboundConversations;
    if (rate > UNANSWERED_LIMIT) out.push({ signal: 'unanswered_rate', action: 'throttle', value: rate, threshold: UNANSWERED_LIMIT });
  }
  if (s.activeConversations > 0) {
    const rate = s.optOuts / s.activeConversations;
    if (rate > OPTOUT_LIMIT) out.push({ signal: 'optout_rate', action: 'pause_followups', value: rate, threshold: OPTOUT_LIMIT });
  }
  const failLimit = Math.max(MIN_FAILURES, FAILURE_FACTOR * s.failuresDailyAvg7d);
  if (s.failures24h > failLimit) out.push({ signal: 'send_failures', action: 'pause_sending_1h', value: s.failures24h, threshold: failLimit });
  return out;
}

export async function loadGuardStats(db: Database, instanceId: string): Promise<GuardStats> {
  const res = await db.execute(sql`
    with sent as (
      select to_phone, max(sent_at) as last_out from outbound_messages
      where instance_id = ${instanceId} and sent_at > now() - interval '24 hours'
      group by to_phone
    ),
    active as (
      select tenant_id, phone_e164 from chats
      where instance_id = ${instanceId}
        and (last_inbound_at > now() - interval '24 hours' or last_outbound_at > now() - interval '24 hours')
    )
    select
      (select count(*) from sent)::int as outbound,
      (select count(*) from sent s left join chats c on c.instance_id = ${instanceId} and c.phone_e164 = s.to_phone
         where c.last_inbound_at is null or c.last_inbound_at < s.last_out)::int as unanswered,
      (select count(*) from active)::int as active,
      (select count(*) from active a join opt_outs o on o.tenant_id = a.tenant_id and o.phone_e164 = a.phone_e164
         where o.created_at > now() - interval '24 hours')::int as optouts,
      (select count(*) from outbound_messages where instance_id = ${instanceId} and status = 'failed'
         and created_at > now() - interval '24 hours')::int as "failures24h",
      (select count(*) from outbound_messages where instance_id = ${instanceId} and status = 'failed'
         and created_at between now() - interval '8 days' and now() - interval '24 hours')::int as "failures7d"
  `);
  const r = rowsOf<Record<string, number>>(res)[0] ?? {};
  return {
    outboundConversations: Number(r.outbound ?? 0),
    unansweredConversations: Number(r.unanswered ?? 0),
    activeConversations: Number(r.active ?? 0),
    optOuts: Number(r.optouts ?? 0),
    failures24h: Number(r.failures24h ?? 0),
    failuresDailyAvg7d: Number(r.failures7d ?? 0) / 7,
  };
}

/** Applies the actions; each one becomes a health event + `guard.event` webhook. */
export async function runGuard(db: Database, instanceId: string, now = new Date()): Promise<GuardAction[]> {
  const [inst] = await db.select().from(instances).where(eq(instances.id, instanceId));
  if (!inst) return [];
  const actions = evaluateGuard(await loadGuardStats(db, instanceId));
  for (const a of actions) {
    const set =
      a.action === 'throttle'
        ? { throttleFactor: sql`least(${instances.throttleFactor}, 0.5)` }
        : a.action === 'pause_followups'
          ? { followupsPaused: true }
          : { sendingPausedUntil: new Date(now.getTime() + 3_600_000) };
    await db.transaction(async (tx) => {
      await tx.update(instances).set({ ...set, updatedAt: now }).where(eq(instances.id, instanceId));
      await recordHealth(tx, { tenantId: inst.tenantId, instanceId, signal: a.signal, action: a.action, value: a.value, threshold: a.threshold });
    });
  }
  return actions;
}
