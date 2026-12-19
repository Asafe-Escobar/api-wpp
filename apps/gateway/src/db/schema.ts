/**
 * Gateway database (own Postgres, docs/gateway-split.md). Every table: id uuid,
 * created_at, updated_at; tenant_id is the CRM tenant (no tenants table here).
 */
import { HEALTH_ACTIONS, HEALTH_SIGNALS, INSTANCE_STATUSES, SEND_KINDS } from '@iabio/gateway-contract';
import { sql } from 'drizzle-orm';
import {
  boolean,
  check,
  foreignKey,
  index,
  integer,
  jsonb,
  numeric,
  pgEnum,
  pgTable,
  real,
  text,
  timestamp,
  unique,
  uniqueIndex,
  uuid,
} from 'drizzle-orm/pg-core';

const tstz = (name: string) => timestamp(name, { withTimezone: true });
const base = () => ({
  id: uuid('id').primaryKey().defaultRandom(),
  createdAt: tstz('created_at').notNull().defaultNow(),
  updatedAt: tstz('updated_at').notNull().defaultNow(),
});

export const instanceStatusEnum = pgEnum('instance_status', INSTANCE_STATUSES);
export const healthSignalEnum = pgEnum('health_signal', HEALTH_SIGNALS);
export const healthActionEnum = pgEnum('health_action', HEALTH_ACTIONS);
export const sendKindEnum = pgEnum('send_kind', SEND_KINDS);
export const OUTBOUND_STATUSES = ['queued', 'sent', 'delivered', 'read', 'failed', 'blocked'] as const;
export const outboundStatusEnum = pgEnum('outbound_status', OUTBOUND_STATUSES);
export const WEBHOOK_STATUSES = ['pending', 'delivered', 'failed'] as const;
export const webhookStatusEnum = pgEnum('webhook_status', WEBHOOK_STATUSES);

export interface DeviceIdentity {
  /** Baileys `browser` tuple, fixed after pairing (SPEC 3.4). */
  browser: [string, string, string];
}

export const instances = pgTable('instances', {
  ...base(),
  tenantId: uuid('tenant_id').notNull(),
  label: text('label'),
  /** E.164, null until paired. */
  phone: text('phone'),
  status: instanceStatusEnum('status').notNull().default('DISCONNECTED'),
  /** Tenant timezone for the 08:00–20:00 window. */
  timezone: text('timezone').notNull().default('America/Sao_Paulo'),
  /** SPEC 3.1.2: off by default; even on, only for contacts with consent. */
  allowColdOutbound: boolean('allow_cold_outbound').notNull().default(false),
  connectedSince: tstz('connected_since'),
  deviceIdentity: jsonb('device_identity').$type<DeviceIdentity>(),
  throttleFactor: real('throttle_factor').notNull().default(1),
  followupsPaused: boolean('followups_paused').notNull().default(false),
  sendingPausedUntil: tstz('sending_paused_until'),
  dailyNewConvoCount: integer('daily_new_convo_count').notNull().default(0),
  /** Local day (instance timezone) of `daily_new_convo_count`, YYYY-MM-DD. */
  dailyNewConvoDate: text('daily_new_convo_date'),
  proxyIp: text('proxy_ip'),
}, (t) => [
  unique('instances_tenant_id_id_key').on(t.tenantId, t.id),
  // A number is paired in one place only (two sessions = ban risk).
  uniqueIndex('instances_phone_key').on(t.phone).where(sql`${t.phone} is not null`),
  check('instances_throttle_range', sql`${t.throttleFactor} > 0 and ${t.throttleFactor} <= 1`),
  index('instances_tenant_idx').on(t.tenantId),
]);

const instanceFk = (name: string, t: { tenantId: never; instanceId: never }) =>
  foreignKey({ name, columns: [t.tenantId, t.instanceId], foreignColumns: [instances.tenantId, instances.id] }).onDelete('cascade');

/** Baileys auth state, every value AES-256-GCM encrypted (SPEC 3.4). */
export const sessions = pgTable('sessions', {
  ...base(),
  tenantId: uuid('tenant_id').notNull(),
  instanceId: uuid('instance_id').notNull(),
  encryptedCreds: text('encrypted_creds').notNull(),
  /** "<type>:<id>" → ciphertext. */
  encryptedKeys: jsonb('encrypted_keys').$type<Record<string, string>>().notNull().default(sql`'{}'::jsonb`),
}, (t) => [
  uniqueIndex('sessions_instance_key').on(t.instanceId),
  instanceFk('sessions_instance_fk', t as never),
]);

/** Number Guard actions (SPEC 3.6). */
export const healthEvents = pgTable('health_events', {
  ...base(),
  tenantId: uuid('tenant_id').notNull(),
  instanceId: uuid('instance_id').notNull(),
  signal: healthSignalEnum('signal').notNull(),
  value: numeric('value', { precision: 12, scale: 4, mode: 'number' }),
  threshold: numeric('threshold', { precision: 12, scale: 4, mode: 'number' }),
  actionTaken: healthActionEnum('action_taken').notNull(),
  details: jsonb('details').$type<Record<string, unknown>>(),
}, (t) => [
  instanceFk('health_events_instance_fk', t as never),
  index('health_events_instance_idx').on(t.instanceId, t.createdAt),
]);

/** Permanent block list per tenant and phone (SPEC 3.1.4). */
export const optOuts = pgTable('opt_outs', {
  ...base(),
  tenantId: uuid('tenant_id').notNull(),
  phoneE164: text('phone_e164').notNull(),
  /** crm = POST /v1/contacts/opt-out; keyword = detected on an inbound message. */
  source: text('source').notNull(),
  instanceId: uuid('instance_id'),
}, (t) => [
  uniqueIndex('opt_outs_tenant_phone_key').on(t.tenantId, t.phoneE164),
  check('opt_outs_source', sql`${t.source} in ('crm', 'keyword')`),
]);

/** One row per lead chat on a number: who wrote, when, and where to answer. */
export const chats = pgTable('chats', {
  ...base(),
  tenantId: uuid('tenant_id').notNull(),
  instanceId: uuid('instance_id').notNull(),
  phoneE164: text('phone_e164').notNull(),
  /** JID to answer on (LID chats answer where the lead wrote). */
  replyJid: text('reply_jid').notNull(),
  lastInboundAt: tstz('last_inbound_at'),
  /** Baileys key of the last inbound message (read receipt). */
  lastInboundKey: jsonb('last_inbound_key').$type<{ remoteJid: string; id: string; fromMe?: boolean; participant?: string }>(),
  lastOutboundAt: tstz('last_outbound_at'),
}, (t) => [
  uniqueIndex('chats_instance_phone_key').on(t.instanceId, t.phoneE164),
  index('chats_tenant_phone_idx').on(t.tenantId, t.phoneE164),
  instanceFk('chats_instance_fk', t as never),
]);

/** Every accepted send; `crm_message_id` makes POST /v1/messages idempotent. No message text here. */
export const outboundMessages = pgTable('outbound_messages', {
  ...base(),
  tenantId: uuid('tenant_id').notNull(),
  instanceId: uuid('instance_id').notNull(),
  crmMessageId: uuid('crm_message_id').notNull(),
  toPhone: text('to_phone').notNull(),
  kind: sendKindEnum('kind').notNull(),
  status: outboundStatusEnum('status').notNull().default('queued'),
  waMessageId: text('wa_message_id'),
  /** First message we sent to this chat (counts against the daily ramp). */
  newConversation: boolean('new_conversation').notNull().default(false),
  reason: text('reason'),
  sentAt: tstz('sent_at'),
}, (t) => [
  uniqueIndex('outbound_messages_crm_id_key').on(t.tenantId, t.crmMessageId),
  index('outbound_messages_instance_idx').on(t.instanceId, t.createdAt),
  index('outbound_messages_phone_idx').on(t.tenantId, t.toPhone, t.createdAt),
  index('outbound_messages_wa_idx').on(t.waMessageId),
  instanceFk('outbound_messages_instance_fk', t as never),
]);

/** Webhook outbox: id is the `eventId`; retried until delivered. */
export const webhookEvents = pgTable('webhook_events', {
  ...base(),
  tenantId: uuid('tenant_id').notNull(),
  type: text('type').notNull(),
  payload: jsonb('payload').$type<unknown>().notNull(),
  /** Same fact → same event (e.g. one message.received per WhatsApp message). */
  dedupeKey: text('dedupe_key'),
  status: webhookStatusEnum('status').notNull().default('pending'),
  attempts: integer('attempts').notNull().default(0),
  nextAttemptAt: tstz('next_attempt_at').notNull().defaultNow(),
  lastError: text('last_error'),
  deliveredAt: tstz('delivered_at'),
}, (t) => [
  uniqueIndex('webhook_events_dedupe_key').on(t.dedupeKey),
  index('webhook_events_pending_idx').on(t.nextAttemptAt).where(sql`${t.status} = 'pending'`),
]);
