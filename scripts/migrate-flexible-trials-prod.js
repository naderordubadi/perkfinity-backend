/**
 * migrate-flexible-trials-prod.js
 *
 * Applies MPB Task 5 (Flexible Trial System: "Free Members OR Free Days — Whichever Comes First")
 * database migration to the LIVE PRODUCTION Neon database (backend/.env.production)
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
  console.log('🚀 MPB TASK 5 (FLEXIBLE TRIALS) PRODUCTION DATABASE MIGRATION');
  console.log('🔗 Target DB: Neon Production (ep-weathered-block)');
  console.log('================================================================\n');

  console.log('1️⃣ Updating "AdminAccessCode" (add trial_days, make member_limit nullable)...');
  await sql`
    ALTER TABLE "AdminAccessCode"
      ADD COLUMN IF NOT EXISTS "trial_days" INT DEFAULT NULL;
  `;
  await sql`
    DO $$
    BEGIN
      ALTER TABLE "AdminAccessCode" ALTER COLUMN "member_limit" DROP NOT NULL;
    EXCEPTION WHEN OTHERS THEN
      NULL;
    END $$;
  `;
  console.log('   ✅ "AdminAccessCode" updated.');

  console.log('2️⃣ Updating "Merchant" (add trial_days, trial_ends_at, trial_warning_sent_at, trial_paused_reason)...');
  await sql`
    ALTER TABLE "Merchant"
      ADD COLUMN IF NOT EXISTS "trial_days" INT DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "trial_ends_at" TIMESTAMPTZ DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "trial_warning_sent_at" TIMESTAMPTZ DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "trial_paused_reason" TEXT DEFAULT NULL;
  `;
  await sql`
    CREATE INDEX IF NOT EXISTS "idx_merchant_trial_ends_at"
      ON "Merchant" ("trial_ends_at")
      WHERE "trial_ends_at" IS NOT NULL;
  `;
  console.log('   ✅ "Merchant" columns & partial index ready.');

  console.log('\n3️⃣ Running Mandatory Pre-Flight information_schema.columns Verification...');
  const cols = await sql`
    SELECT table_name, column_name, data_type, is_nullable
    FROM information_schema.columns
    WHERE table_schema = 'public'
      AND (
        (table_name = 'AdminAccessCode' AND column_name IN ('member_limit', 'trial_days'))
        OR (table_name = 'Merchant' AND column_name IN ('billing_starts_at_member_count', 'trial_days', 'trial_ends_at', 'trial_warning_sent_at', 'trial_paused_reason'))
      )
    ORDER BY table_name, column_name;
  `;
  console.table(cols);

  if (cols.length !== 7) {
    throw new Error(`Expected 7 verified columns in information_schema.columns, found ${cols.length}`);
  }
  const memberLimitCol = cols.find(c => c.table_name === 'AdminAccessCode' && c.column_name === 'member_limit');
  if (!memberLimitCol || memberLimitCol.is_nullable !== 'YES') {
    throw new Error('AdminAccessCode.member_limit is not nullable!');
  }

  console.log('4️⃣ Executing Probe SELECTs on "Merchant" and "AdminAccessCode"...');
  const mProbe = await sql`
    SELECT id, business_name, member_limit, billing_starts_at_member_count, trial_days, trial_ends_at, trial_warning_sent_at, trial_paused_reason
    FROM "Merchant"
    LIMIT 1;
  `;
  const acProbe = await sql`
    SELECT id, code, type, member_limit, trial_days
    FROM "AdminAccessCode"
    LIMIT 1;
  `;
  console.log(`   ✅ Probe SELECT "Merchant" OK (${mProbe.length} row sampled)`);
  console.log(`   ✅ Probe SELECT "AdminAccessCode" OK (${acProbe.length} row sampled)`);
  console.log('\n🎉 PRODUCTION DATABASE MIGRATION & PRE-FLIGHT VERIFICATION PASSED!');
}

main().catch((err) => {
  console.error('\n❌ PRODUCTION MIGRATION FAILED:', err);
  process.exit(1);
});
