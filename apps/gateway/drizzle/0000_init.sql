CREATE TYPE "public"."health_action" AS ENUM('none', 'throttle', 'pause_followups', 'pause_sending_1h', 'pause_instance', 'queue_hold', 'alert');--> statement-breakpoint
CREATE TYPE "public"."health_signal" AS ENUM('unanswered_rate', 'optout_rate', 'send_failures', 'unexpected_disconnect', 'auth_error', 'ramp_exceeded');--> statement-breakpoint
CREATE TYPE "public"."instance_status" AS ENUM('DISCONNECTED', 'PAIRING', 'CONNECTED', 'PAUSED', 'BLOCKED_OR_LOGGED_OUT');--> statement-breakpoint
CREATE TYPE "public"."outbound_status" AS ENUM('queued', 'sent', 'delivered', 'read', 'failed', 'blocked');--> statement-breakpoint
CREATE TYPE "public"."send_kind" AS ENUM('reply', 'followup', 'human');--> statement-breakpoint
CREATE TYPE "public"."webhook_status" AS ENUM('pending', 'delivered', 'failed');--> statement-breakpoint
CREATE TABLE "chats" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	"tenant_id" uuid NOT NULL,
	"instance_id" uuid NOT NULL,
	"phone_e164" text NOT NULL,
	"reply_jid" text NOT NULL,
	"last_inbound_at" timestamp with time zone,
	"last_inbound_key" jsonb,
	"last_outbound_at" timestamp with time zone
);
--> statement-breakpoint
CREATE TABLE "health_events" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	"tenant_id" uuid NOT NULL,
	"instance_id" uuid NOT NULL,
	"signal" "health_signal" NOT NULL,
	"value" numeric(12, 4),
	"threshold" numeric(12, 4),
	"action_taken" "health_action" NOT NULL,
	"details" jsonb
);
--> statement-breakpoint
CREATE TABLE "instances" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	"tenant_id" uuid NOT NULL,
	"label" text,
	"phone" text,
	"status" "instance_status" DEFAULT 'DISCONNECTED' NOT NULL,
	"timezone" text DEFAULT 'America/Sao_Paulo' NOT NULL,
	"allow_cold_outbound" boolean DEFAULT false NOT NULL,
	"connected_since" timestamp with time zone,
	"device_identity" jsonb,
	"throttle_factor" real DEFAULT 1 NOT NULL,
	"followups_paused" boolean DEFAULT false NOT NULL,
	"sending_paused_until" timestamp with time zone,
	"daily_new_convo_count" integer DEFAULT 0 NOT NULL,
	"daily_new_convo_date" text,
	"proxy_ip" text,
	CONSTRAINT "instances_tenant_id_id_key" UNIQUE("tenant_id","id"),
	CONSTRAINT "instances_throttle_range" CHECK ("instances"."throttle_factor" > 0 and "instances"."throttle_factor" <= 1)
);
--> statement-breakpoint
CREATE TABLE "opt_outs" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	"tenant_id" uuid NOT NULL,
	"phone_e164" text NOT NULL,
	"source" text NOT NULL,
	"instance_id" uuid,
	CONSTRAINT "opt_outs_source" CHECK ("opt_outs"."source" in ('crm', 'keyword'))
);
--> statement-breakpoint
CREATE TABLE "outbound_messages" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	"tenant_id" uuid NOT NULL,
	"instance_id" uuid NOT NULL,
	"crm_message_id" uuid NOT NULL,
	"to_phone" text NOT NULL,
	"kind" "send_kind" NOT NULL,
	"status" "outbound_status" DEFAULT 'queued' NOT NULL,
	"wa_message_id" text,
	"new_conversation" boolean DEFAULT false NOT NULL,
	"reason" text,
	"sent_at" timestamp with time zone
);
--> statement-breakpoint
CREATE TABLE "sessions" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	"tenant_id" uuid NOT NULL,
	"instance_id" uuid NOT NULL,
	"encrypted_creds" text NOT NULL,
	"encrypted_keys" jsonb DEFAULT '{}'::jsonb NOT NULL
);
--> statement-breakpoint
CREATE TABLE "webhook_events" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	"tenant_id" uuid NOT NULL,
	"type" text NOT NULL,
	"payload" jsonb NOT NULL,
	"dedupe_key" text,
	"status" "webhook_status" DEFAULT 'pending' NOT NULL,
	"attempts" integer DEFAULT 0 NOT NULL,
	"next_attempt_at" timestamp with time zone DEFAULT now() NOT NULL,
	"last_error" text,
	"delivered_at" timestamp with time zone
);
--> statement-breakpoint
ALTER TABLE "chats" ADD CONSTRAINT "chats_instance_fk" FOREIGN KEY ("tenant_id","instance_id") REFERENCES "public"."instances"("tenant_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "health_events" ADD CONSTRAINT "health_events_instance_fk" FOREIGN KEY ("tenant_id","instance_id") REFERENCES "public"."instances"("tenant_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "outbound_messages" ADD CONSTRAINT "outbound_messages_instance_fk" FOREIGN KEY ("tenant_id","instance_id") REFERENCES "public"."instances"("tenant_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "sessions" ADD CONSTRAINT "sessions_instance_fk" FOREIGN KEY ("tenant_id","instance_id") REFERENCES "public"."instances"("tenant_id","id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "chats_instance_phone_key" ON "chats" USING btree ("instance_id","phone_e164");--> statement-breakpoint
CREATE INDEX "chats_tenant_phone_idx" ON "chats" USING btree ("tenant_id","phone_e164");--> statement-breakpoint
CREATE INDEX "health_events_instance_idx" ON "health_events" USING btree ("instance_id","created_at");--> statement-breakpoint
CREATE UNIQUE INDEX "instances_phone_key" ON "instances" USING btree ("phone") WHERE "instances"."phone" is not null;--> statement-breakpoint
CREATE INDEX "instances_tenant_idx" ON "instances" USING btree ("tenant_id");--> statement-breakpoint
CREATE UNIQUE INDEX "opt_outs_tenant_phone_key" ON "opt_outs" USING btree ("tenant_id","phone_e164");--> statement-breakpoint
CREATE UNIQUE INDEX "outbound_messages_crm_id_key" ON "outbound_messages" USING btree ("tenant_id","crm_message_id");--> statement-breakpoint
CREATE INDEX "outbound_messages_instance_idx" ON "outbound_messages" USING btree ("instance_id","created_at");--> statement-breakpoint
CREATE INDEX "outbound_messages_phone_idx" ON "outbound_messages" USING btree ("tenant_id","to_phone","created_at");--> statement-breakpoint
CREATE INDEX "outbound_messages_wa_idx" ON "outbound_messages" USING btree ("wa_message_id");--> statement-breakpoint
CREATE UNIQUE INDEX "sessions_instance_key" ON "sessions" USING btree ("instance_id");--> statement-breakpoint
CREATE UNIQUE INDEX "webhook_events_dedupe_key" ON "webhook_events" USING btree ("dedupe_key");--> statement-breakpoint
CREATE INDEX "webhook_events_pending_idx" ON "webhook_events" USING btree ("next_attempt_at") WHERE "webhook_events"."status" = 'pending';