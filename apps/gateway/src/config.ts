import { z } from 'zod';
import { parseEncryptionKey, type EncryptionKey } from './core/index.js';

const schema = z
  .object({
    LOG_LEVEL: z.string().default('info'),
    DATABASE_URL: z.string().min(1),
    REDIS_URL: z.string().min(1).default('redis://127.0.0.1:6379'),
    /** Bearer token the CRM uses on /v1 (private network or TLS only). */
    GATEWAY_API_TOKEN: z.string().min(32),
    /** CRM endpoint for webhooks, e.g. https://crm.internal/internal/gateway/events */
    CRM_WEBHOOK_URL: z.url(),
    /** HMAC-SHA256 secret shared with the CRM. */
    WEBHOOK_SECRET: z.string().min(32),
    GATEWAY_HOST: z.string().default('0.0.0.0'),
    GATEWAY_PORT: z.coerce.number().int().default(3002),
    /** baileys = the product; cloud = WhatsApp Cloud API (Meta), for tests only. */
    WHATSAPP_PROVIDER: z.enum(['baileys', 'cloud']).default('baileys'),
    // --- cloud
    WHATSAPP_TOKEN: z.string().optional(),
    WHATSAPP_PHONE_NUMBER_ID: z.string().optional(),
    WHATSAPP_API_VERSION: z.string().default('v25.0'),
    WEBHOOK_VERIFY_TOKEN: z.string().optional(),
    /** POST /webhook must carry a valid X-Hub-Signature-256 (required with cloud). */
    META_APP_SECRET: z.string().optional(),
    /** CRM tenant that owns the Cloud API number. */
    CLOUD_TENANT_ID: z.uuid().optional(),
    // --- baileys
    /** 32 bytes base64/hex: AES-256-GCM key of the WhatsApp sessions. */
    SESSION_ENCRYPTION_KEY: z.string().optional(),
  })
  .superRefine((c, ctx) => {
    const need = c.WHATSAPP_PROVIDER === 'cloud'
      ? (['WHATSAPP_TOKEN', 'WHATSAPP_PHONE_NUMBER_ID', 'WEBHOOK_VERIFY_TOKEN', 'META_APP_SECRET', 'CLOUD_TENANT_ID'] as const)
      : (['SESSION_ENCRYPTION_KEY'] as const);
    for (const k of need) if (!c[k]) ctx.addIssue({ code: 'custom', path: [k], message: `${k} is required with WHATSAPP_PROVIDER=${c.WHATSAPP_PROVIDER}` });
  });

export type GatewayConfig = z.infer<typeof schema> & { sessionKeys: EncryptionKey[] };

export function loadConfig(env: NodeJS.ProcessEnv = process.env): GatewayConfig {
  const c = schema.parse(env);
  const sessionKeys = c.SESSION_ENCRYPTION_KEY ? [parseEncryptionKey(c.SESSION_ENCRYPTION_KEY, 'SESSION_ENCRYPTION_KEY')] : [];
  return { ...c, sessionKeys };
}
