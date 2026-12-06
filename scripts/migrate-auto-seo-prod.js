/**
 * migrate-auto-seo-prod.js
 *
 * Applies Ongoing Task 8 (Automated Website-to-SEO Enrichment Engine)
 * migration to the LIVE PRODUCTION Neon database (backend/.env.production)
 * and runs mandatory pre-flight information_schema.columns + probe SELECT verification.
 */

const path = require('path');
const dotenv = require('dotenv');
const { neon } = require('@neondatabase/serverless');

dotenv.config({ path: path.resolve(__dirname, '../.env.production') });

const dbUrl = process.env.DATABASE_URL || '';
if (!dbUrl) {
  console.error('❌ ERROR: DATABASE_URL not found in backend/.env.production!');
  process.exit(1);
}
if (!dbUrl.includes('ep-weathered-block')) {
  console.error('❌ SAFETY STOP: DATABASE_URL in .env.production does not match expected Production endpoint (ep-weathered-block)!');
  process.exit(1);
}

const sql = neon(dbUrl);

async function main() {
  console.log('================================================================');
  console.log('🚀 ONGOING TASK 8 (AUTO SEO ENRICHMENT) PRODUCTION DB MIGRATION');
  console.log('🔗 Target DB: Neon Production (ep-weathered-block)');
  console.log('================================================================\n');

  console.log('1️⃣ Adding automated SEO columns to "Merchant"...');
  await sql`
    ALTER TABLE "Merchant"
      ADD COLUMN IF NOT EXISTS "seo_niche_headline" TEXT DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "seo_summary" TEXT DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "seo_keywords" TEXT[] DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "seo_enrichment_status" TEXT DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "seo_enriched_at" TIMESTAMPTZ DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "seo_source_url" TEXT DEFAULT NULL;
  `;
  await sql`
    CREATE INDEX IF NOT EXISTS "idx_merchant_seo_pending"
      ON "Merchant" ("seo_enrichment_status")
      WHERE "seo_enrichment_status" = 'pending';
  `;
  console.log('   ✅ Columns & partial index ready.');

  console.log('\n2️⃣ Running Mandatory Pre-Flight information_schema.columns Verification...');
  const cols = await sql`
    SELECT table_name, column_name, data_type, is_nullable
    FROM information_schema.columns
    WHERE table_schema = 'public'
      AND table_name = 'Merchant'
      AND column_name IN (
        'seo_niche_headline', 'seo_summary', 'seo_keywords',
        'seo_enrichment_status', 'seo_enriched_at', 'seo_source_url'
      )
    ORDER BY column_name;
  `;
  console.table(cols);
  if (cols.length !== 6) {
    throw new Error(`Expected 6 SEO columns on "Merchant", found ${cols.length}`);
  }

  console.log('3️⃣ Executing Probe SELECT on "Merchant"...');
  const probe = await sql`
    SELECT id, business_name, seo_niche_headline, seo_summary, seo_keywords,
           seo_enrichment_status, seo_enriched_at, seo_source_url
    FROM "Merchant"
    LIMIT 1;
  `;
  console.log(`   ✅ Probe SELECT "Merchant" OK (${probe.length} row sampled)`);
  console.log('\n🎉 PRODUCTION DATABASE MIGRATION & PRE-FLIGHT VERIFICATION PASSED!');
}

main().catch((err) => {
  console.error('\n❌ PRODUCTION MIGRATION FAILED:', err);
  process.exit(1);
});
