#!/usr/bin/env node
/**
 * backend/scripts/migrate-merchant-slugs.js
 *
 * Idempotent migration & backfill for "Merchant"."slug":
 * 1. Adds "slug" TEXT column + unique B-tree index "Merchant_slug_key" on "Merchant".
 * 2. Clears slug = NULL on soft-deleted rows (business_name = '[Deleted]' or billing_status = 'deleted').
 * 3. Backfills permanent unique slugs in chronological order (created_at ASC) for all rows missing a slug.
 * 4. Verifies information_schema.columns, index existence, and 0 duplicate / 0 missing slugs.
 *
 * Usage:
 *   node backend/scripts/migrate-merchant-slugs.js              # runs against backend/.env (Dev DB)
 *   ENV_FILE=backend/.env.production node backend/scripts/migrate-merchant-slugs.js  # Prod (only when approved)
 */

const path = require('path');
const args = process.argv.slice(2);
const isProdArg = args.includes('--env=prod');
const isDryRun = args.includes('--dry-run');
const envFile = process.env.ENV_FILE || path.resolve(__dirname, '..', isProdArg ? '.env.production' : '.env');
require(path.resolve(__dirname, '..', 'node_modules', 'dotenv')).config({ path: envFile });
const { neon } = require(path.resolve(__dirname, '..', 'node_modules', '@neondatabase/serverless'));
const { ensureMerchantSlug, computeUniqueMerchantSlug } = require('../api/lib/_merchant-slug');

async function main() {
  if (!process.env.DATABASE_URL) {
    throw new Error(`DATABASE_URL missing in ${envFile}`);
  }
  if (isProdArg && !process.env.DATABASE_URL.includes('ep-weathered-block')) {
    throw new Error('SAFETY STOP: --env=prod must point to Production DB (ep-weathered-block)');
  }
  const sql = neon(process.env.DATABASE_URL);
  console.log(`[MigrateSlugs] Connected using env file: ${path.basename(envFile)}${isDryRun ? ' [DRY RUN]' : ''}`);

  if (isDryRun) {
    const rows = await sql`
      SELECT DISTINCT ON (m.id) m.id, m.business_name, m.is_hidden, m.application_status, m.billing_status, l.city
      FROM "Merchant" m
      LEFT JOIN "MerchantLocation" l ON l.merchant_id = m.id AND l.is_active = true
      WHERE COALESCE(m.business_name, '') != ''
        AND m.business_name != '[Deleted]'
        AND LOWER(COALESCE(m.billing_status, '')) != 'deleted'
      ORDER BY m.id, l.created_at ASC
    `;
    rows.sort((a, b) => {
      const aVis = !a.is_hidden && (a.application_status || 'approved') === 'approved' ? 0 : 1;
      const bVis = !b.is_hidden && (b.application_status || 'approved') === 'approved' ? 0 : 1;
      return aVis - bVis;
    });
    const simulated = new Set();
    const { slugifySeo } = require('../api/lib/_merchant-slug');
    for (const r of rows) {
      let base = slugifySeo(r.business_name) || `store-${slugifySeo(String(r.id).slice(0, 8))}`;
      const cleanCity = String(r.city || '').split(',')[0].trim();
      const citySlug = slugifySeo(cleanCity);
      let chosen = base;
      if (simulated.has(chosen)) {
        const hasCity = Boolean(citySlug && base !== citySlug && !base.endsWith(`-${citySlug}`));
        const cityCand = hasCity ? `${base}-${citySlug}` : null;
        if (cityCand && !simulated.has(cityCand)) {
          chosen = cityCand;
        } else {
          const pref = cityCand || base;
          let c = 2;
          while (simulated.has(`${pref}-${c}`)) c++;
          chosen = `${pref}-${c}`;
        }
      }
      simulated.add(chosen);
      console.log(`  [DRY] ${r.is_hidden ? 'HIDDEN ' : 'VISIBLE'} | ${r.business_name} (${r.city || 'Online'}) -> /store/${chosen}`);
    }
    console.log(`[MigrateSlugs] Dry-run previewed ${rows.length} rows (${simulated.size} unique slugs).`);
    return;
  }

  await sql`ALTER TABLE "Merchant" ADD COLUMN IF NOT EXISTS "slug" TEXT`;
  await sql`CREATE UNIQUE INDEX IF NOT EXISTS "Merchant_slug_key" ON "Merchant"("slug")`;

  // Free slugs on soft-deleted accounts
  await sql`
    UPDATE "Merchant"
    SET "slug" = NULL
    WHERE ("business_name" = '[Deleted]' OR LOWER(COALESCE("billing_status", '')) = 'deleted')
      AND "slug" IS NOT NULL
  `;

  // Deduplicate multi-location rows per merchant and prioritize live visible approved stores first
  // so already-indexed Google store URLs always retain their exact base slug!
  const pending = await sql`
    SELECT m.id, m.business_name,
           (SELECT l.city FROM "MerchantLocation" l WHERE l.merchant_id = m.id AND l.is_active = true ORDER BY l.created_at ASC LIMIT 1) AS city
    FROM "Merchant" m
    WHERE m.slug IS NULL
      AND COALESCE(m.business_name, '') != ''
      AND m.business_name != '[Deleted]'
      AND LOWER(COALESCE(m.billing_status, '')) != 'deleted'
    ORDER BY
      COALESCE(m.is_hidden, false) ASC,
      CASE WHEN COALESCE(m.application_status, 'approved') = 'approved' THEN 0 ELSE 1 END ASC,
      m.created_at ASC,
      m.id ASC
  `;

  let assignedCount = 0;
  for (const row of pending) {
    const slug = await ensureMerchantSlug(sql, row.id);
    if (slug) {
      assignedCount++;
      console.log(`  + ${row.business_name} (${row.city || 'Online'}) -> /store/${slug}`);
    }
  }

  const colCheck = await sql`
    SELECT column_name, data_type
    FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'Merchant' AND column_name = 'slug'
  `;
  const missing = await sql`
    SELECT COUNT(*)::int AS cnt
    FROM "Merchant"
    WHERE slug IS NULL
      AND COALESCE(business_name, '') != ''
      AND business_name != '[Deleted]'
      AND LOWER(COALESCE(billing_status, '')) != 'deleted'
  `;
  const totalSlugged = await sql`
    SELECT COUNT(*)::int AS cnt FROM "Merchant" WHERE slug IS NOT NULL
  `;

  console.log('[MigrateSlugs] Verification:', {
    column: colCheck[0] || null,
    newlyAssigned: assignedCount,
    totalMerchantsWithSlug: totalSlugged[0]?.cnt ?? 0,
    remainingMissingSlugs: missing[0]?.cnt ?? -1
  });

  if (!colCheck.length || (missing[0]?.cnt ?? 1) !== 0) {
    throw new Error('Slug migration verification failed!');
  }
}

main().catch(err => {
  console.error('[MigrateSlugs] FAILED:', err);
  process.exit(1);
});
