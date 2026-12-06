-- ============================================================================
-- MPB Task 5 (formerly Task 7): Flexible Trial System ("Free Members OR Free Days")
-- Run against Neon Dev FIRST, verify via pre-flight SELECT below, then run on Prod
-- before deploying backend code.
-- ============================================================================

-- 1. AdminAccessCode: support nullable trial_days alongside nullable member_limit
ALTER TABLE "AdminAccessCode"
  ADD COLUMN IF NOT EXISTS "trial_days" INT DEFAULT NULL;

DO $$
BEGIN
  ALTER TABLE "AdminAccessCode" ALTER COLUMN "member_limit" DROP NOT NULL;
EXCEPTION WHEN OTHERS THEN
  NULL;
END $$;

-- 2. Merchant: track time-based trial duration, start/end clock, warning dedup, and pause reason
ALTER TABLE "Merchant"
  ADD COLUMN IF NOT EXISTS "trial_days" INT DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "trial_ends_at" TIMESTAMPTZ DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "trial_warning_sent_at" TIMESTAMPTZ DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "trial_paused_reason" TEXT DEFAULT NULL;

CREATE INDEX IF NOT EXISTS "idx_merchant_trial_ends_at"
  ON "Merchant" ("trial_ends_at")
  WHERE "trial_ends_at" IS NOT NULL;

-- ============================================================================
-- 3. Pre-Flight Verification Query (run right after applying migration):
-- ============================================================================
-- SELECT table_name, column_name, data_type, is_nullable
-- FROM information_schema.columns
-- WHERE table_schema = 'public'
--   AND (
--     (table_name = 'AdminAccessCode' AND column_name IN ('member_limit', 'trial_days'))
--     OR (table_name = 'Merchant' AND column_name IN ('billing_starts_at_member_count', 'trial_days', 'trial_ends_at', 'trial_warning_sent_at', 'trial_paused_reason'))
--   )
-- ORDER BY table_name, column_name;
--
-- Probe SELECT check:
-- SELECT id, business_name, trial_days, trial_ends_at, trial_warning_sent_at, trial_paused_reason FROM "Merchant" LIMIT 1;
-- SELECT id, code, member_limit, trial_days FROM "AdminAccessCode" LIMIT 1;
