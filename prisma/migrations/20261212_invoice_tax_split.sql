-- ============================================================================
-- MPB Task 1: California Digital Sales Tax (SB 122) — Invoice Tax Split
-- Run against Neon Dev (ep-bold-night) FIRST, verify via pre-flight SELECT below,
-- then run on Prod BEFORE deploying backend code.
-- ============================================================================

-- 1. Add pre-tax subtotal, state/local tax, and total paid columns on quoted "Invoice"
ALTER TABLE "Invoice"
  ADD COLUMN IF NOT EXISTS "subtotal_cents" INTEGER,
  ADD COLUMN IF NOT EXISTS "tax_cents" INTEGER NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS "total_paid_cents" INTEGER;

-- 2. Backfill historical pre-SB 122 rows cleanly (zero sales tax prior to Jan 1, 2027)
UPDATE "Invoice"
SET
  subtotal_cents   = COALESCE(subtotal_cents, amount_cents),
  tax_cents        = COALESCE(tax_cents, 0),
  total_paid_cents = COALESCE(total_paid_cents, amount_cents)
WHERE subtotal_cents IS NULL
   OR total_paid_cents IS NULL;

-- ============================================================================
-- 3. Pre-Flight Verification Queries (must pass BEFORE deploying code)
-- ============================================================================
-- SELECT table_name, column_name, data_type, is_nullable, column_default
-- FROM information_schema.columns
-- WHERE table_schema = 'public'
--   AND table_name = 'Invoice'
--   AND column_name IN ('amount_cents', 'subtotal_cents', 'tax_cents', 'total_paid_cents', 'revenue_type')
-- ORDER BY column_name;
--
-- Probe SELECT check:
-- SELECT id, merchant_id, amount_cents, COALESCE(subtotal_cents, amount_cents) AS effective_pretax_cents,
--        COALESCE(tax_cents, 0) AS tax_cents, COALESCE(total_paid_cents, amount_cents) AS total_paid_cents,
--        revenue_type, status
-- FROM "Invoice"
-- ORDER BY created_at DESC
-- LIMIT 3;
