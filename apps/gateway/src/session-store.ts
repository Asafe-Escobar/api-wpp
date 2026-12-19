/**
 * SessionStore (SPEC 5.2 / 3.4): Baileys auth state in `sessions`, every value
 * AES-256-GCM encrypted and bound (AAD) to its tenant, instance and key name.
 */
import type { AuthKV } from '@iabio/whatsapp-provider';
import { and, eq, sql } from 'drizzle-orm';
import { decryptSecret, encryptSecret, type EncryptionKey } from './core/index.js';
import type { DbOrTx } from './db/client.js';
import { sessions } from './db/schema.js';

const aad = (tenantId: string, instanceId: string, name: string) => `${tenantId}:wa-session:${instanceId}:${name}`;

export function pgAuthKV(db: DbOrTx, keys: EncryptionKey[], tenantId: string, instanceId: string): AuthKV {
  const where = and(eq(sessions.tenantId, tenantId), eq(sessions.instanceId, instanceId));
  return {
    async readCreds() {
      const [row] = await db.select({ c: sessions.encryptedCreds }).from(sessions).where(where);
      return row ? decryptSecret(row.c, aad(tenantId, instanceId, 'creds'), keys) : null;
    },
    async writeCreds(json) {
      const encryptedCreds = encryptSecret(json, aad(tenantId, instanceId, 'creds'), keys);
      await db
        .insert(sessions)
        .values({ tenantId, instanceId, encryptedCreds })
        .onConflictDoUpdate({ target: sessions.instanceId, set: { encryptedCreds, updatedAt: new Date() } });
    },
    async readKeys(names) {
      const [row] = await db.select({ k: sessions.encryptedKeys }).from(sessions).where(where);
      const out: Record<string, string | undefined> = {};
      for (const n of names) {
        const env = row?.k[n];
        out[n] = env ? decryptSecret(env, aad(tenantId, instanceId, n), keys) : undefined;
      }
      return out;
    },
    async writeKeys(entries) {
      const set: Record<string, string> = {};
      const del: string[] = [];
      for (const [n, v] of Object.entries(entries)) {
        if (v === null) del.push(n);
        else set[n] = encryptSecret(v, aad(tenantId, instanceId, n), keys);
      }
      await db
        .update(sessions)
        .set({ encryptedKeys: sql`(${sessions.encryptedKeys} - ${del}::text[]) || ${JSON.stringify(set)}::jsonb`, updatedAt: new Date() })
        .where(where);
    },
  };
}

export async function deleteSession(db: DbOrTx, tenantId: string, instanceId: string): Promise<void> {
  await db.delete(sessions).where(and(eq(sessions.tenantId, tenantId), eq(sessions.instanceId, instanceId)));
}
