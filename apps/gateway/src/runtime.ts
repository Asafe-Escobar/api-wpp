/** OutboundQueue on BullMQ: one queue per instance, concurrency 1, short retention. */
import type { StatusUpdate } from '@iabio/whatsapp-provider';
import { DelayedError, Queue, Worker, type Job } from 'bullmq';
import { and, count, eq, gt, sql } from 'drizzle-orm';
import type { Redis } from 'ioredis';
import type { Logger } from './core/index.js';
import type { Database } from './db/client.js';
import { chats, healthEvents, instances, optOuts, outboundMessages } from './db/schema.js';
import { emit, recordHealth } from './events.js';
import type { InstanceManager } from './instance-manager.js';
import { processOutbound, type OutboundJob, type WorkerDeps, type WorkerOutcome } from './outbound.js';
import { hasRecentAlerts, localDate, newConversationsToday } from './views.js';

/** Jobs carry phone numbers and text: keep them in Redis only briefly (LGPD). */
export const RETENTION = { removeOnComplete: { age: 3600, count: 1000 }, removeOnFail: { age: 24 * 3600 } } as const;
export const outboundQueueName = (instanceId: string) => `outbound-${instanceId}`;
export const JOB_OPTS = { attempts: 3, backoff: { type: 'exponential', delay: 5_000 }, ...RETENTION } as const;

export function dbWorkerDeps(db: Database, manager: Pick<InstanceManager, 'socket'>): WorkerDeps {
  return {
    now: () => new Date(),
    random: Math.random,
    sleep: (ms) => new Promise((r) => setTimeout(r, ms)),
    async instance(id) {
      const [i] = await db.select().from(instances).where(eq(instances.id, id));
      if (!i) return null;
      return {
        tenantId: i.tenantId,
        status: i.status,
        connectedSince: i.connectedSince,
        throttleFactor: i.throttleFactor,
        sendingPausedUntil: i.sendingPausedUntil,
        followupsPaused: i.followupsPaused,
        hasRecentAlerts: await hasRecentAlerts(db, id),
        dailyNewConversations: newConversationsToday(i),
        timezone: i.timezone,
      };
    },
    async message(id) {
      const [m] = await db.select({ status: outboundMessages.status, newConversation: outboundMessages.newConversation }).from(outboundMessages).where(eq(outboundMessages.id, id));
      return m ?? null;
    },
    async isOptedOut(tenantId, phone) {
      const [r] = await db.select({ id: optOuts.id }).from(optOuts).where(and(eq(optOuts.tenantId, tenantId), eq(optOuts.phoneE164, phone)));
      return !!r;
    },
    async chat(instanceId, phone) {
      const [c] = await db.select().from(chats).where(and(eq(chats.instanceId, instanceId), eq(chats.phoneE164, phone)));
      return c ? { replyJid: c.replyJid, lastInboundAt: c.lastInboundAt, lastInboundKey: c.lastInboundKey } : null;
    },
    socket: (id) => manager.socket(id),
    async messagesLastMinute(instanceId) {
      const [r] = await db
        .select({ n: count() })
        .from(outboundMessages)
        .where(and(eq(outboundMessages.instanceId, instanceId), gt(outboundMessages.sentAt, new Date(Date.now() - 60_000))));
      return Number(r?.n ?? 0);
    },
    async rampExceeded(instanceId, tenantId) {
      const [i] = await db.select({ tz: instances.timezone }).from(instances).where(eq(instances.id, instanceId));
      const today = localDate(new Date(), i?.tz ?? 'America/Sao_Paulo');
      const [seen] = await db
        .select({ id: healthEvents.id })
        .from(healthEvents)
        .where(and(eq(healthEvents.instanceId, instanceId), eq(healthEvents.signal, 'ramp_exceeded'), gt(healthEvents.createdAt, new Date(Date.now() - 86_400_000))))
        .limit(1);
      if (!seen) await recordHealth(db, { tenantId, instanceId, signal: 'ramp_exceeded', action: 'queue_hold', details: { day: today } });
    },
  };
}

/** Applies the worker's outcome to the database (+ `message.status` webhook). */
export async function applyOutcome(db: Database, job: OutboundJob, out: WorkerOutcome): Promise<void> {
  if (out.action === 'sent') {
    const now = new Date();
    await db.transaction(async (tx) => {
      await tx.update(outboundMessages).set({ status: 'sent', waMessageId: out.waMessageId, sentAt: now, updatedAt: now }).where(eq(outboundMessages.id, job.outboundId));
      await tx.update(chats).set({ lastOutboundAt: now, updatedAt: now }).where(and(eq(chats.instanceId, job.instanceId), eq(chats.phoneE164, job.toPhone)));
      if (out.newConversation) {
        const [i] = await tx.select({ tz: instances.timezone }).from(instances).where(eq(instances.id, job.instanceId));
        const today = localDate(now, i!.tz);
        await tx
          .update(instances)
          .set({
            dailyNewConvoCount: sql`case when ${instances.dailyNewConvoDate} = ${today} then ${instances.dailyNewConvoCount} + 1 else 1 end`,
            dailyNewConvoDate: today,
          })
          .where(eq(instances.id, job.instanceId));
      }
      await emit(tx, job.tenantId, 'message.status', { crmMessageId: job.crmMessageId, instanceId: job.instanceId, status: 'sent', waMessageId: out.waMessageId }, `st:${job.outboundId}:sent`);
    });
  } else if (out.action === 'blocked') {
    await markFinal(db, job, 'blocked', out.reason);
  }
}

export async function markFinal(db: Database, job: OutboundJob, status: 'blocked' | 'failed', reason: string): Promise<void> {
  await db.transaction(async (tx) => {
    const done = await tx
      .update(outboundMessages)
      .set({ status, reason, updatedAt: new Date() })
      .where(and(eq(outboundMessages.id, job.outboundId), eq(outboundMessages.status, 'queued')))
      .returning({ id: outboundMessages.id });
    if (done.length) await emit(tx, job.tenantId, 'message.status', { crmMessageId: job.crmMessageId, instanceId: job.instanceId, status, reason }, `st:${job.outboundId}:${status}`);
  });
}

export class OutboundWorkers {
  private readonly workers = new Map<string, Worker>();
  private readonly queues = new Map<string, Queue>();

  constructor(private readonly o: { db: Database; redis: Redis; deps: WorkerDeps; log: Logger }) {}

  queue(instanceId: string): Queue {
    let q = this.queues.get(instanceId);
    if (!q) this.queues.set(instanceId, (q = new Queue(outboundQueueName(instanceId), { connection: this.o.redis })));
    return q;
  }

  async enqueue(job: OutboundJob): Promise<void> {
    this.ensure(job.instanceId);
    await this.queue(job.instanceId).add('outbound.text', job, { jobId: job.outboundId, ...JOB_OPTS });
  }

  ensure(instanceId: string): void {
    if (this.workers.has(instanceId)) return;
    const w = new Worker<OutboundJob>(outboundQueueName(instanceId), (job, token) => this.handle(job, token), {
      connection: this.o.redis,
      concurrency: 1,
      ...RETENTION,
    });
    w.on('failed', (job, err) => {
      if (!job || job.attemptsMade < (job.opts.attempts ?? 1)) return;
      this.o.log.error({ err: err.message, instanceId }, 'outbound failed for good');
      void markFinal(this.o.db, job.data, 'failed', 'send_error').catch(() => {});
    });
    this.workers.set(instanceId, w);
  }

  private async handle(job: Job<OutboundJob>, token?: string): Promise<void> {
    const out = await processOutbound(job.data, this.o.deps);
    if (out.action === 'delay') {
      await job.moveToDelayed(out.until.getTime(), token);
      throw new DelayedError();
    }
    if (out.action === 'blocked') this.o.log.warn({ instanceId: job.data.instanceId, reason: out.reason }, 'outbound blocked');
    await applyOutcome(this.o.db, job.data, out);
  }

  async close(): Promise<void> {
    await Promise.all([...this.workers.values()].map((w) => w.close()));
    await Promise.all([...this.queues.values()].map((q) => q.close()));
  }
}

export type { StatusUpdate };
