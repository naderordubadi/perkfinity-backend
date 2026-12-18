/**
 * Perkfinity Automated Merchant SEO Enrichment Cron
 * Runs nightly at 9:04 AM UTC (co-located with 9:00 / 9:02 crons to share warm Neon compute)
 * via Vercel Cron. Processes up to 10 pending or newly added visible/hidden merchants & Pre-Setups
 * (with or without an official website, using grounded Google/Maps/Yelp fallback when needed),
 * ensures permanent slugs exist, and pings IndexNow for non-hidden enriched stores.
 */

const { neon } = require('@neondatabase/serverless');
const { enrichMerchantSeo } = require('../_seo-enrichment');
const { ensureMerchantSlug, buildMerchantIndexNowUrls, pingIndexNowUrls } = require('../lib/_merchant-slug');

const INTERNAL_TEST_NAMES = ['Safebox', 'Best Bakery', 'Fit Tailor Shop'];

async function runSeoEnrichmentCron(sql, opts = {}) {
  const limit = Math.min(25, Math.max(1, parseInt(opts.limit || 10, 10) || 10));
  const candidates = await sql`
    SELECT m.id, m.slug, m.business_name, m.business_presence, m.is_hidden, l.city
    FROM "Merchant" m
    LEFT JOIN "MerchantLocation" l ON l.merchant_id = m.id AND l.is_active = true
    WHERE (m.seo_enrichment_status IS NULL OR m.seo_enrichment_status = 'pending')
      AND m.business_name != '[Deleted]'
      AND COALESCE(m.application_status, 'approved') != 'declined'
      AND COALESCE(m.billing_status, '') NOT IN ('deleted', 'cancelled')
    ORDER BY m.is_hidden ASC, m.created_at DESC
    LIMIT ${limit}
  `;

  let enriched = 0;
  let fallback = 0;
  let skipped = 0;
  const indexUrls = [];

  for (const m of candidates) {
    if (INTERNAL_TEST_NAMES.includes(String(m.business_name || '').trim())) {
      skipped++;
      continue;
    }
    const assignedSlug = m.slug || await ensureMerchantSlug(sql, m.id).catch(() => null);
    const res = await enrichMerchantSeo(sql, m.id, { timeoutMs: 9500, ...opts });
    if (res.status === 'enriched') {
      enriched++;
      if (!m.is_hidden) {
        indexUrls.push(
          ...buildMerchantIndexNowUrls({
            slug: assignedSlug,
            businessName: m.business_name,
            businessPresence: m.business_presence,
            city: m.city
          })
        );
      }
    } else if (res.status === 'fallback') {
      fallback++;
    } else {
      skipped++;
    }
    await new Promise(r => setTimeout(r, 350));
  }

  if (indexUrls.length > 0) {
    await pingIndexNowUrls(indexUrls);
  }

  return {
    scanned: candidates.length,
    enriched,
    fallback,
    skipped,
    indexnow_urls: indexUrls.length
  };
}

module.exports = async (req, res) => {
  const cronSecret = process.env.CRON_SECRET;
  const authHeader = req.headers.authorization;
  if (cronSecret && authHeader !== `Bearer ${cronSecret}`) {
    return res.status(401).json({ success: false, error: 'Unauthorized' });
  }
  const DATABASE_URL = process.env.DATABASE_URL;
  if (!DATABASE_URL) {
    return res.status(500).json({ success: false, error: 'DATABASE_URL not configured' });
  }
  const sql = neon(DATABASE_URL);
  try {
    const stats = await runSeoEnrichmentCron(sql);
    return res.status(200).json({ success: true, stats });
  } catch (err) {
    console.error('[EnrichSeoCron] Fatal error:', err);
    return res.status(500).json({ success: false, error: err?.message || 'Cron failed' });
  }
};

module.exports.runSeoEnrichmentCron = runSeoEnrichmentCron;
