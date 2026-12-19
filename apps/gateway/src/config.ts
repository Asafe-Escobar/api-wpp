import { z } from 'zod';
import { parseEncryptionKey, type EncryptionKey } from './core/index.js';

const schema = z.object({
  LOG_LEVEL: z.string().default('info'),
  DATABASE_URL: z.string().min(1),
  REDIS_URL: z.string().min(1).default('redis://127.0.0.1:6379'),
  /** Bearer token the CRM uses on /v1 (private network or TLS only). */
  GATEWAY_API_TOKEN: z.string().min(32),
  /** CRM endpoint for webhooks, e.g. https://crm.internal/internal/gateway/events */
  CRM_WEBHOOK_URL: z.url(),
  /** HMAC-SHA256 secret shared with the CRM. */
  WEBHOOK_SECRET: z.string().min(32),
  /** 32 bytes base64/hex: AES-256-GCM key of the WhatsApp sessions. */
  SESSION_ENCRYPTION_KEY: z.string().min(1),
  GATEWAY_HOST: z.string().default('0.0.0.0'),
  GATEWAY_PORT: z.coerce.number().int().default(3002),
});

export type GatewayConfig = z.infer<typeof schema> & { sessionKeys: EncryptionKey[] };

export function loadConfig(env: NodeJS.ProcessEnv = process.env): GatewayConfig {
  const c = schema.parse(env);
  return { ...c, sessionKeys: [parseEncryptionKey(c.SESSION_ENCRYPTION_KEY, 'SESSION_ENCRYPTION_KEY')] };
}
