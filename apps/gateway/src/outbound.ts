/**
 * SPEC section 3 rules shared by admission (POST /v1/messages) and the
 * OutboundQueue worker, as pure functions + injected state.
 */
import type { SendRejectReason } from '@iabio/gateway-contract';
import type { DriverSocket, OutboundText, WaMessageKey } from '@iabio/whatsapp-provider';
import {
  DEFAULT_RAMP,
  MIN_REPLY_DELAY_MS,
  canSendMessage,
  canStartNewConversation,
  getRampLimits,
  isWithinAllowedHours,
  nextAllowedTime,
  typingDelayMs,
} from './core/index.js';
import type { InstanceStatus } from '@iabio/gateway-contract';

/** No lead message for this long → the message is proactive (08:00–20:00 only). */
export const PROACTIVE_AFTER_MS = 24 * 3_600_000;
export const SHORTENERS = /\b(bit\.ly|tinyurl\.com|goo\.gl|t\.co|ow\.ly|is\.gd|buff\.ly|cutt\.ly|rebrand\.ly|shorturl\.at|encurtador\.com\.br|tiny\.cc|s\.id)\//i;
export const LINK = /\bhttps?:\/\/|\bwww\.|\b[a-z0-9-]+\.(com|com\.br|net|org|br|io|app|link|me)\b/i;

export const isProactive = (kind: OutboundText['kind'], lastInboundAt: Date | null, now: Date) =>
  kind === 'followup' || !lastInboundAt || now.getTime() - lastInboundAt.getTime() > PROACTIVE_AFTER_MS;

export type OutboundJob = OutboundText & { outboundId: string };

export interface InstanceState {
  tenantId: string;
  status: InstanceStatus;
  connectedSince: Date | null;
  throttleFactor: number;
  sendingPausedUntil: Date | null;
  followupsPaused: boolean;
  hasRecentAlerts: boolean;
  dailyNewConversations: number;
  timezone: string;
}

export interface ChatState {
  replyJid: string;
  lastInboundAt: Date | null;
  lastInboundKey: WaMessageKey | null;
}

export interface WorkerDeps {
  now(): Date;
  random(): number;
  sleep(ms: number): Promise<void>;
  instance(instanceId: string): Promise<InstanceState | null>;
  /** Current row status + whether it opens a new conversation. */
  message(outboundId: string): Promise<{ status: string; newConversation: boolean } | null>;
  isOptedOut(tenantId: string, phone: string): Promise<boolean>;
  chat(instanceId: string, phone: string): Promise<ChatState | null>;
  socket(instanceId: string): DriverSocket | undefined;
  /** Messages sent by the instance in the last 60 s. */
  messagesLastMinute(instanceId: string): Promise<number>;
  /** Daily ceiling hit: record once a day (health event, message stays queued). */
  rampExceeded(instanceId: string, tenantId: string): Promise<void>;
}

export type WorkerOutcome =
  | { action: 'sent'; waMessageId: string; newConversation: boolean }
  | { action: 'skipped' }
  | { action: 'blocked'; reason: SendRejectReason | 'unknown_instance' }
  | { action: 'delay'; until: Date; reason: string };

/** Runs right before sending: anything that changed since admission is checked again. */
export async function processOutbound(job: OutboundJob, deps: WorkerDeps): Promise<WorkerOutcome> {
  const row = await deps.message(job.outboundId);
  if (!row || row.status !== 'queued') return { action: 'skipped' };
  const now = deps.now();
  const later = (ms: number, reason: string): WorkerOutcome => ({ action: 'delay', until: new Date(now.getTime() + ms), reason });

  const inst = await deps.instance(job.instanceId);
  if (!inst || inst.tenantId !== job.tenantId) return { action: 'blocked', reason: 'unknown_instance' };
  if (await deps.isOptedOut(job.tenantId, job.toPhone)) return { action: 'blocked', reason: 'opted_out' };
  if (job.kind === 'followup' && inst.followupsPaused) return { action: 'blocked', reason: 'followup_not_allowed' };
  const sock = deps.socket(job.instanceId);
  if (inst.status !== 'CONNECTED' || !sock) return later(5 * 60_000, `instance_${inst.status.toLowerCase()}`);
  if (inst.sendingPausedUntil && inst.sendingPausedUntil > now) return { action: 'delay', until: inst.sendingPausedUntil, reason: 'sending_paused' };

  const chat = await deps.chat(job.instanceId, job.toPhone);
  if (isProactive(job.kind, chat?.lastInboundAt ?? null, now) && !isWithinAllowedHours(now, inst.timezone)) {
    return { action: 'delay', until: nextAllowedTime(now, inst.timezone), reason: 'outside_hours' };
  }

  const limits = getRampLimits({ connectedSince: inst.connectedSince, now, throttleFactor: inst.throttleFactor, hasRecentAlerts: inst.hasRecentAlerts }, DEFAULT_RAMP);
  if (limits.throttledToZero) return later(3_600_000, 'throttled_to_zero');
  if (row.newConversation && !canStartNewConversation(inst.dailyNewConversations, limits)) {
    await deps.rampExceeded(job.instanceId, job.tenantId);
    return later(3_600_000, 'ramp_daily');
  }
  if (!canSendMessage(await deps.messagesLastMinute(job.instanceId), limits)) {
    return later(60_000 - (now.getTime() % 60_000) + Math.floor(deps.random() * 5_000), 'ramp_minute');
  }

  // SPEC 3.3: read receipt, never < 2 s after the lead, typing presence.
  const jid = chat?.replyJid ?? `${job.toPhone.slice(1)}@s.whatsapp.net`;
  if (chat?.lastInboundKey) {
    await sock.readMessages([chat.lastInboundKey]);
    const wait = (chat.lastInboundAt?.getTime() ?? 0) + MIN_REPLY_DELAY_MS - deps.now().getTime();
    if (wait > 0) await deps.sleep(wait);
  }
  await sock.sendPresence('composing', jid);
  await deps.sleep(typingDelayMs(job.text, deps.random));
  await sock.sendPresence('paused', jid);
  const { waMessageId } = await sock.sendText(jid, job.text);
  return { action: 'sent', waMessageId, newConversation: row.newConversation };
}
