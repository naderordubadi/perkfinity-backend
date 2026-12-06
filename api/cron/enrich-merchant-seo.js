/**
 * Perkfinity Automated Merchant SEO Enrichment Cron
 * Runs nightly at 9:04 AM UTC (co-located with 9:00 / 9:02 crons to share warm Neon compute)
 * via Vercel Cron. Processes up to 10 pending or newly added visible/hidden merchants & Pre-Setups
 * that have an official website, and pings IndexNow for non-hidden enriched stores.
 */

const { neon } = require('@neondatabase/serverless');
const { enrichMerchantSeo } = require('../_seo-enrichment');

const INTERNAL_TEST_NAMES = ['Safebox', 'Best Bakery', 'Fit Tailor Shop'];

function slugifySeo(text) {
  return String(text || '')
    .toLowerCase()
    .trim()
    .replace(/['’]/g, '')
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');
}

async function pingIndexNowUrls(urls) {
  if (!Array.isArray(urls) || !urls.length) return;
  if (process.env.NODE_ENV === 'test' || process.env.DISABLE_INDEXNOW === 'true') return;
  if (!process.env.VERCEL && process.env.NODE_ENV !== 'production') return;
  try {
    const key = '4f8b2e9c7a1d6035b8e4c2a9f1d7063e';
    await fetch('https://api.indexnow.org/indexnow', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json; charset=utf-8' },
      body: JSON.stringify({
        host: 'www.perkfinity.net',
        key,
        keyLocation: `https://www.perkfinity.net/${key}.txt`,
        urlList: [...new Set(urls)]
      }),
      signal: AbortSignal.timeout(2000)
    });
  } catch (err) {
    console.warn('[EnrichSeoCron] IndexNow warning:', err?.message || err);
  }
}

async function runSeoEnrichmentCron(sql, opts = {}) {
  const limit = Math.min(25, Math.max(1, parseInt(opts.limit || 10, 10) || 10));
  const candidates = await sql`
    SELECT m.id, m.business_name, m.business_presence, m.is_hidden, l.city
    FROM "Merchant" m
    LEFT JOIN "MerchantLocation" l ON l.merchant_id = m.id AND l.is_active = true
    WHERE m.website IS NOT NULL
      AND TRIM(m.website) != ''
      AND (m.seo_enrichment_status IS NULL OR m.seo_enrichment_status = 'pending')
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
    const res = await enrichMerchantSeo(sql, m.id, { timeoutMs: 8500, ...opts });
    if (res.status === 'enriched') {
      enriched++;
      if (!m.is_hidden) {
        const slug = slugifySeo(m.business_name);
        if (slug) indexUrls.push(`https://www.perkfinity.net/store/${slug}`);
        if (m.business_presence === 'online') {
          indexUrls.push('https://www.perkfinity.net/codes');
        } else {
          indexUrls.push('https://www.perkfinity.net/localperks', 'https://www.perkfinity.net/deals/orange-county');
          const cs = slugifySeo(m.city);
          if (cs && cs !== 'orange-county' && !cs.endsWith('-county')) {
            indexUrls.push(`https://www.perkfinity.net/deals/${cs}`);
          }
        }
      }
    } else if (res.status === 'fallback') {
      fallback++;
    } else {
      skipped++;
    }
    await new Promise(r => setTimeout(r, 400));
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
    console.error('[EnrichSeoCron] Error:', err);
    return res.status(500).json({ success: false, error: err?.message || 'Internal server error' });
  }
};

module.exports.runSeoEnrichmentCron = runSeoEnrichmentCron;
