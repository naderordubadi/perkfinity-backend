-- ============================================================================
-- Ongoing Task 8: Automated Website-to-SEO Enrichment Engine (Option 1)
-- Run against Neon Dev FIRST, verify via pre-flight SELECT below, then run on
-- Prod before deploying backend/website code.
-- ============================================================================

ALTER TABLE "Merchant"
  ADD COLUMN IF NOT EXISTS "seo_niche_headline" TEXT DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "seo_summary" TEXT DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "seo_keywords" TEXT[] DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "seo_enrichment_status" TEXT DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "seo_enriched_at" TIMESTAMPTZ DEFAULT NULL,
  ADD COLUMN IF NOT EXISTS "seo_source_url" TEXT DEFAULT NULL;

CREATE INDEX IF NOT EXISTS "idx_merchant_seo_pending"
  ON "Merchant" ("seo_enrichment_status")
  WHERE "seo_enrichment_status" = 'pending';

-- ============================================================================
-- Pre-Flight Verification Query:
-- ============================================================================
-- SELECT table_name, column_name, data_type, is_nullable
-- FROM information_schema.columns
-- WHERE table_schema = 'public'
--   AND table_name = 'Merchant'
--   AND column_name IN (
--     'seo_niche_headline', 'seo_summary', 'seo_keywords',
--     'seo_enrichment_status', 'seo_enriched_at', 'seo_source_url'
--   )
-- ORDER BY column_name;
--
-- Probe SELECT check:
-- SELECT id, business_name, seo_niche_headline, seo_summary, seo_keywords,
--        seo_enrichment_status, seo_enriched_at, seo_source_url
-- FROM "Merchant" LIMIT 1;
