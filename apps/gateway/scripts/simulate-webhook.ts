/**
 * Sends Meta-shaped webhooks to the local gateway: verification (GET), one text
 * message and one delivery status (POST). Signs with META_APP_SECRET when set.
 *   pnpm --filter ./apps/gateway webhook:simulate
 * Env: GATEWAY_URL (default http://localhost:3002), WHATSAPP_PHONE_NUMBER_ID,
 * WEBHOOK_VERIFY_TOKEN, META_APP_SECRET, FROM (lead digits), TEXT.
 */
import { createHmac } from 'node:crypto';
import { metaStatus, metaTextMessage } from './meta-payloads.js';

const base = (process.env.GATEWAY_URL ?? `http://localhost:${process.env.GATEWAY_PORT ?? 3002}`).replace(/\/$/, '');
const phoneNumberId = process.env.WHATSAPP_PHONE_NUMBER_ID ?? '106540352242922';
const secret = process.env.META_APP_SECRET;

async function post(label: string, payload: unknown) {
  const body = JSON.stringify(payload);
  const headers: Record<string, string> = { 'content-type': 'application/json' };
  if (secret) headers['x-hub-signature-256'] = `sha256=${createHmac('sha256', secret).update(body).digest('hex')}`;
  const res = await fetch(`${base}/webhook`, { method: 'POST', headers, body });
  console.log(`${label}: ${res.status} ${await res.text()}`);
}

const challenge = String(Date.now());
const verify = await fetch(`${base}/webhook?hub.mode=subscribe&hub.verify_token=${encodeURIComponent(process.env.WEBHOOK_VERIFY_TOKEN ?? '')}&hub.challenge=${challenge}`);
const echoed = await verify.text();
console.log(`GET /webhook: ${verify.status} ${echoed === challenge ? '(challenge ok)' : echoed}`);

const id = `wamid.SIMULATED${Date.now()}`;
await post('POST /webhook (message)', metaTextMessage(phoneNumberId, { id, ...(process.env.FROM ? { from: process.env.FROM } : {}), ...(process.env.TEXT ? { text: process.env.TEXT } : {}) }));
await post('POST /webhook (status)', metaStatus(phoneNumberId, { id: 'wamid.SIMULATED-OUTBOUND', status: 'delivered' }));
