-- ============================================================================
-- MPB Task 5: Pre-Setup Dynamic Trial + 2-Step Card on Claim
-- Run against Neon Dev (ep-bold-night) FIRST, verify via pre-flight SELECT below,
-- then run on Prod BEFORE deploying backend code.
-- ============================================================================

-- 1. Merchant: add require_card_on_claim (defaults FALSE so all existing Pre-Setups stay untouched),
--    claim_details_saved_at (Step 1 owner details saved, awaiting Step 2 card capture),
--    and private non-public billing address columns (used strictly for Stripe & CA SB-122 tax).
ALTER TABLE "Merchant"
  ADD COLUMN IF NOT EXISTS "require_card_on_claim" BOOLEAN NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS "claim_details_saved_at" TIMESTAMPTZ DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "billing_address" TEXT DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "billing_city" TEXT DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "billing_state" TEXT DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "billing_postal_code" TEXT DEFAULT NULL;

-- ============================================================================
-- 2. Pre-Flight Verification Query (run right after applying migration):
-- ============================================================================
-- SELECT table_name, column_name, data_type, is_nullable, column_default
-- FROM information_schema.columns
-- WHERE table_schema = 'public'
--   AND table_name = 'Merchant'
--   AND column_name IN (
--     'require_card_on_claim',
--     'claim_details_saved_at',
--     'billing_address',
--     'billing_city',
--     'billing_state',
--     'billing_postal_code'
--   )
-- ORDER BY column_name;
--
-- Probe SELECT check:
-- SELECT id, business_name, is_presetup, is_claimed, require_card_on_claim,
--        claim_details_saved_at, billing_postal_code
-- FROM "Merchant"
-- LIMIT 1;
