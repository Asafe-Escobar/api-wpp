import { randomBytes } from 'node:crypto';
import { PGlite } from '@electric-sql/pglite';
import { drizzle } from 'drizzle-orm/pglite';
import { migrate } from 'drizzle-orm/pglite/migrator';
import { parseEncryptionKey } from '../src/core/index.js';
import { MIGRATIONS_FOLDER, type Database } from '../src/db/client.js';
import * as schema from '../src/db/schema.js';
import { instances } from '../src/db/schema.js';

export const T = '11111111-1111-4111-8111-111111111111';
export const T2 = '33333333-3333-4333-8333-333333333333';
export const sessionKeys = [parseEncryptionKey(randomBytes(32).toString('base64'), 'TEST_KEY')];

export async function createTestDb(): Promise<{ db: Database; close(): Promise<void> }> {
  const client = await PGlite.create();
  const db = drizzle(client, { schema });
  await migrate(db, { migrationsFolder: MIGRATIONS_FOLDER });
  return { db: db as unknown as Database, close: () => client.close() };
}

export async function newInstance(db: Database, values: Partial<typeof instances.$inferInsert> = {}) {
  const [i] = await db.insert(instances).values({ tenantId: T, ...values }).returning();
  return i!;
}

export const tick = () => new Promise((r) => setTimeout(r, 20));
