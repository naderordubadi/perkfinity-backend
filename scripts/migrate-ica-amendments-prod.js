/**
 * migrate-ica-amendments-prod.js
 *
 * Applies the Immutable Original ICA Snapshot + Electronic Amendments
 * schema migration to the LIVE PRODUCTION Neon database (backend/.env.production),
 * idempotently backfills existing signed contractors' frozen ICA snapshots
 * (preserving Judy Tarany's original June 22, 2026 created_at signing timestamp),
 * and runs mandatory information_schema.columns + probe SELECT verification.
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
const JUDY_CONTRACTOR_ID = '5be9002d-c817-469d-9c0b-1aeb66bab938';

async function main() {
  console.log('================================================================');
  console.log('🚀 ICA SNAPSHOT & ELECTRONIC AMENDMENTS PROD DB MIGRATION');
  console.log('🔗 Target DB: Neon Production (ep-weathered-block)');
  console.log('================================================================\n');

  console.log('1️⃣ Adding ICA snapshot columns to "Contractor"...');
  await sql`
    ALTER TABLE "Contractor"
      ADD COLUMN IF NOT EXISTS "ica_signed_at" TIMESTAMP(3) DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "ica_signature_name" TEXT DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "ica_signed_snapshot" JSONB DEFAULT NULL;
  `;
  console.log('   ✅ "Contractor" columns ready.');

  console.log('2️⃣ Creating "ContractorAmendment" table and indexes...');
  await sql`
    CREATE TABLE IF NOT EXISTS "ContractorAmendment" (
      "id"                          TEXT PRIMARY KEY,
      "contractor_id"               TEXT NOT NULL,
      "amendment_number"            INTEGER NOT NULL,
      "status"                      TEXT NOT NULL DEFAULT 'pending_rep',
      "prev_commission_rate"        DECIMAL(5, 4),
      "prev_duration_months"        INTEGER,
      "prev_retainer_cents"         INTEGER,
      "prev_signup_bonus_cents"     INTEGER,
      "new_commission_rate"         DECIMAL(5, 4) NOT NULL,
      "new_duration_months"         INTEGER,
      "new_retainer_cents"          INTEGER NOT NULL DEFAULT 0,
      "new_signup_bonus_cents"      INTEGER NOT NULL DEFAULT 0,
      "apply_to_existing_merchants" BOOLEAN NOT NULL DEFAULT false,
      "notes"                       TEXT,
      "admin_signatory"             TEXT NOT NULL,
      "admin_signed_at"             TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
      "admin_ip"                    TEXT,
      "rep_signature_name"          TEXT,
      "rep_signed_at"               TIMESTAMP(3),
      "rep_ip"                      TEXT,
      "rep_user_agent"              TEXT,
      "sent_at"                     TIMESTAMP(3),
      "voided_at"                   TIMESTAMP(3),
      "void_reason"                 TEXT,
      "created_at"                  TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
      "updated_at"                  TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
    );
  `;
  await sql`
    CREATE UNIQUE INDEX IF NOT EXISTS "ContractorAmendment_contractor_id_amendment_number_key"
      ON "ContractorAmendment" ("contractor_id", "amendment_number");
  `;
  await sql`
    CREATE INDEX IF NOT EXISTS "ContractorAmendment_contractor_id_idx"
      ON "ContractorAmendment" ("contractor_id");
  `;
  await sql`
    ALTER TABLE "ContractorAmendment"
      ADD COLUMN IF NOT EXISTS "territory_action" TEXT NOT NULL DEFAULT 'unchanged',
      ADD COLUMN IF NOT EXISTS "prev_territory_label" TEXT,
      ADD COLUMN IF NOT EXISTS "prev_territory_zips" TEXT[] NOT NULL DEFAULT '{}',
      ADD COLUMN IF NOT EXISTS "new_territory_label" TEXT,
      ADD COLUMN IF NOT EXISTS "new_territory_zips" TEXT[] NOT NULL DEFAULT '{}';
  `;
  console.log('   ✅ "ContractorAmendment" table, columns & indexes ready.');

  console.log('3️⃣ Backfilling immutable ICA snapshots for existing signed contractors...');
  const signedContractors = await sql`
    SELECT c.*, r.commission_rate, r.commission_duration_months, r.retainer_cents, r.signup_bonus_cents
    FROM "Contractor" c
    LEFT JOIN "ContractorCompensationRule" r ON r.contractor_id = c.id
    WHERE c.ica_status = 'signed' AND c.ica_signed_snapshot IS NULL
    ORDER BY c.created_at ASC;
  `;

  let stripeClient = null;
  if (process.env.STRIPE_SECRET_KEY) {
    try {
      stripeClient = require('stripe')(process.env.STRIPE_SECRET_KEY);
    } catch (_) {
      stripeClient = null;
    }
  }

  for (const ctr of signedContractors) {
    const [terr] = await sql`
      SELECT zip_codes
      FROM "ContractorTerritory"
      WHERE contractor_id = ${ctr.id} AND status = 'active'
      LIMIT 1;
    `;

    let stripeBusinessType = null;
    if (stripeClient && ctr.stripe_account_id) {
      try {
        const stripeAcc = await stripeClient.accounts.retrieve(ctr.stripe_account_id);
        stripeBusinessType = stripeAcc && stripeAcc.business_type ? stripeAcc.business_type : null;
      } catch (e) {
        console.warn(`   ⚠️ Stripe lookup skipped for ${ctr.full_name}: ${e.message}`);
      }
    }

    // Judy Tarany's updated_at was modified on 2026-12-16 during profile/comp testing;
    // preserve her original 2026-06-22 ICA date via created_at.
    const signedAt = ctr.id === JUDY_CONTRACTOR_ID
      ? new Date(ctr.created_at)
      : new Date(ctr.ica_signed_at || ctr.updated_at || ctr.created_at);

    const snapshot = {
      contractorName: ctr.legal_name || ctr.full_name,
      contractorEmail: ctr.email,
      entityType: ctr.entity_type || null,
      stripeBusinessType,
      agreementDate: signedAt.toISOString(),
      territoryZips: terr && Array.isArray(terr.zip_codes) ? terr.zip_codes : [],
      commissionRate: ctr.commission_rate != null ? Number(ctr.commission_rate) : 0.25,
      commissionDurationMonths: ctr.commission_duration_months !== undefined ? ctr.commission_duration_months : null,
      retainerAmount: (Number(ctr.retainer_cents) || 0) / 100,
      signupBonusAmount: (Number(ctr.signup_bonus_cents) || 0) / 100,
      isSigned: true,
      signatureName: ctr.ica_signature_name || ctr.full_name,
      companySignatory: ctr.ica_company_signatory || 'Nader Ordubadi',
      signedDate: signedAt.toISOString(),
      snapshotCapturedAt: new Date().toISOString()
    };

    await sql`
      UPDATE "Contractor"
      SET ica_signed_at       = COALESCE(ica_signed_at, ${signedAt.toISOString()}::timestamp),
          ica_signature_name  = COALESCE(ica_signature_name, ${ctr.full_name}),
          ica_signed_snapshot = ${JSON.stringify(snapshot)}::jsonb
      WHERE id = ${ctr.id} AND ica_signed_snapshot IS NULL;
    `;
    console.log(`   ✅ Frozen ICA snapshot saved for ${ctr.full_name} (${ctr.id}) — signedAt=${signedAt.toISOString()}`);
  }

  console.log('\n4️⃣ Running Mandatory Pre-Flight information_schema.columns Verification...');
  const contractorCols = await sql`
    SELECT table_name, column_name, data_type, is_nullable
    FROM information_schema.columns
    WHERE table_schema = 'public'
      AND table_name = 'Contractor'
      AND column_name IN ('ica_signed_at', 'ica_signature_name', 'ica_signed_snapshot')
    ORDER BY column_name;
  `;
  console.table(contractorCols);
  if (contractorCols.length !== 3) {
    throw new Error(`Expected 3 new columns on "Contractor", found ${contractorCols.length}`);
  }

  const amendmentCols = await sql`
    SELECT column_name, data_type, is_nullable
    FROM information_schema.columns
    WHERE table_schema = 'public'
      AND table_name = 'ContractorAmendment'
    ORDER BY ordinal_position;
  `;
  console.table(amendmentCols);
  if (amendmentCols.length !== 31) {
    throw new Error(`Expected 31 columns on "ContractorAmendment", found ${amendmentCols.length}`);
  }

  console.log('5️⃣ Executing Probe SELECTs & Reviewing Frozen Snapshots...');
  const verifiedSnapshots = await sql`
    SELECT id, full_name, ica_status, ica_signed_at, ica_signature_name,
           ica_signed_snapshot->>'contractorName' AS snap_name,
           ica_signed_snapshot->>'commissionRate' AS snap_rate,
           ica_signed_snapshot->>'commissionDurationMonths' AS snap_months,
           ica_signed_snapshot->>'signupBonusAmount' AS snap_bonus,
           ica_signed_snapshot->>'agreementDate' AS snap_date
    FROM "Contractor"
    WHERE ica_status = 'signed'
    ORDER BY created_at ASC;
  `;
  console.table(verifiedSnapshots);

  const probeAmendments = await sql`SELECT COUNT(*)::int AS total FROM "ContractorAmendment";`;
  console.log(`   ✅ Probe SELECT "ContractorAmendment" OK (count=${probeAmendments[0].total})`);
  console.log('\n🎉 PRODUCTION DATABASE MIGRATION & PRE-FLIGHT VERIFICATION PASSED!');
}

main().catch((err) => {
  console.error('\n❌ PRODUCTION MIGRATION FAILED:', err);
  process.exit(1);
});
