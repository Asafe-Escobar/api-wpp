/**
 * WhatsApp Cloud API (Meta, official) — TEST ONLY, the product uses Baileys. Sending goes through the Graph API;
 * inbound messages and statuses arrive on the webhook (`/webhook`). No pairing,
 * QR or presence here.
 */
import { createHmac, timingSafeEqual } from 'node:crypto';
import type { NormalizedInbound } from './normalize.js';
import { isE164, normalizePhone } from './phone.js';
import type { DriverSocket, InboundMessage } from './types.js';

type Any = Record<string, any>; // eslint-disable-line @typescript-eslint/no-explicit-any

export interface CloudConfig {
  token: string;
  phoneNumberId: string;
  /** e.g. v25.0 */
  apiVersion: string;
  fetch?: typeof fetch;
}

/** Graph API error (the token never goes into it). */
export class CloudApiError extends Error {
  constructor(
    readonly httpStatus: number,
    readonly code: number | undefined,
    message: string,
    readonly fbtraceId?: string,
  ) {
    super(message);
    this.name = 'CloudApiError';
  }
}

export function createCloudClient(cfg: CloudConfig) {
  const doFetch = cfg.fetch ?? fetch;
  const url = `https://graph.facebook.com/${cfg.apiVersion}/${cfg.phoneNumberId}/messages`;

  /** POST /{phone_number_id}/messages, text type. `to` in E.164 or digits. */
  async function sendWhatsAppMessage(to: string, text: string): Promise<{ waMessageId: string }> {
    const res = await doFetch(url, {
      method: 'POST',
      headers: { Authorization: `Bearer ${cfg.token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ messaging_product: 'whatsapp', recipient_type: 'individual', to: to.replace(/\D/g, ''), type: 'text', text: { body: text } }),
    });
    const body = (await res.json().catch(() => ({}))) as Any;
    if (!res.ok) {
      const e = body?.error ?? {};
      throw new CloudApiError(res.status, e.code, `Graph API ${res.status}: ${e.message ?? 'error'}${e.error_subcode ? ` (subcode ${e.error_subcode})` : ''}`, e.fbtrace_id);
    }
    const id = body?.messages?.[0]?.id;
    if (typeof id !== 'string') throw new CloudApiError(res.status, undefined, 'Graph API: no message id in response');
    return { waMessageId: id };
  }

  return { sendWhatsAppMessage };
}

/** DriverSocket over the Cloud API: only sending; presence/read are no-ops. */
export function cloudSocket(client: ReturnType<typeof createCloudClient>): DriverSocket {
  const none = async () => {};
  return {
    sendText: (toJid, text) => client.sendWhatsAppMessage(toJid.split('@')[0]!, text),
    sendPresence: none,
    readMessages: none,
    requestPairingCode: async () => {
      throw new Error('pairing is not supported with the Cloud API');
    },
    end: none,
    logout: none,
  };
}

/** X-Hub-Signature-256: "sha256=<hex HMAC-SHA256 of the raw body with the app secret>". */
export function verifyMetaSignature(rawBody: Buffer | string, header: string | undefined, appSecret: string): boolean {
  if (!header?.startsWith('sha256=')) return false;
  const expected = createHmac('sha256', appSecret).update(rawBody).digest();
  const got = Buffer.from(header.slice(7), 'hex');
  return got.length === expected.length && timingSafeEqual(got, expected);
}

export interface CloudStatus {
  waMessageId: string;
  status: 'sent' | 'delivered' | 'read' | 'failed';
  error?: { code?: number; title?: string };
}

const str = (v: unknown): string | undefined => (typeof v === 'string' && v.length > 0 ? v : undefined);
const TYPES: Record<string, InboundMessage['type']> = { text: 'text', image: 'image', audio: 'audio', voice: 'audio', document: 'document', location: 'location' };

/** Webhook payload → inbound messages + statuses of `phoneNumberId` (others ignored). */
export function parseCloudWebhook(payload: unknown, phoneNumberId: string, instanceId: string): { inbound: NormalizedInbound[]; statuses: CloudStatus[] } {
  const inbound: NormalizedInbound[] = [];
  const statuses: CloudStatus[] = [];
  const p = payload as Any;
  if (p?.object !== 'whatsapp_business_account') return { inbound, statuses };
  for (const entry of p.entry ?? []) {
    for (const change of entry?.changes ?? []) {
      const v = change?.value as Any | undefined;
      if (change?.field !== 'messages' || !v || v.metadata?.phone_number_id !== phoneNumberId) continue;
      for (const m of v.messages ?? []) {
        const from = normalizePhone(`+${String(m?.from ?? '').replace(/\D/g, '')}`);
        if (!m?.id || !from || !isE164(from)) continue;
        const type = TYPES[m.type] ?? 'other';
        let text: string | undefined;
        if (m.type === 'text') text = str(m.text?.body);
        else if (m.type === 'image' || m.type === 'document' || m.type === 'video') text = str(m[m.type]?.caption);
        else if (m.type === 'location') text = [str(m.location?.name), str(m.location?.address), `${m.location?.latitude},${m.location?.longitude}`].filter(Boolean).join(' - ');
        else if (m.type === 'button') text = str(m.button?.text);
        else if (m.type === 'interactive') text = str(m.interactive?.button_reply?.title) ?? str(m.interactive?.list_reply?.title);
        const r = m.referral as Any | undefined;
        const adContext = r
          ? {
              ...(str(r.source_id) ? { sourceId: r.source_id } : {}),
              ...(str(r.source_url) ? { sourceUrl: r.source_url } : {}),
              ...(str(r.ctwa_clid) ? { ctwaClid: r.ctwa_clid } : {}),
              ...(str(r.headline) ? { headline: r.headline } : {}),
              ...(str(r.body) ? { body: r.body } : {}),
            }
          : undefined;
        const ts = Number(m.timestamp ?? 0);
        const waId = from.slice(1);
        inbound.push({
          message: {
            instanceId,
            messageId: m.id,
            fromPhone: from,
            timestamp: new Date((ts > 0 ? ts : Date.now() / 1000) * 1000).toISOString(),
            type,
            ...(text ? { text } : {}),
            ...(adContext && Object.keys(adContext).length ? { adContext } : {}),
            raw: { id: m.id, type: m.type, timestamp: ts, ...(adContext ? { referral: adContext } : {}) },
          },
          key: { remoteJid: waId, id: m.id, fromMe: false },
          replyJid: `${waId}@s.whatsapp.net`,
        });
      }
      for (const s of v.statuses ?? []) {
        if (!s?.id || !['sent', 'delivered', 'read', 'failed'].includes(s.status)) continue;
        const err = s.errors?.[0];
        statuses.push({ waMessageId: s.id, status: s.status, ...(err ? { error: { code: err.code, title: err.title } } : {}) });
      }
    }
  }
  return { inbound, statuses };
}
