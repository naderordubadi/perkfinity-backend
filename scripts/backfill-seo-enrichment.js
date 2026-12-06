/**
 * backend/scripts/backfill-seo-enrichment.js
 *
 * One-time / on-demand backfill for Automated Website-to-SEO Enrichment across all
 * visible AND hidden real merchants & Pre-Setups.
 *
 * Usage:
 *   node backend/scripts/backfill-seo-enrichment.js --env=dev [--limit=3] [--force] [--dry-run]
 *   node backend/scripts/backfill-seo-enrichment.js --env=prod [--limit=50] [--force] [--dry-run]
 */

const path = require('path');
const dotenv = require('dotenv');
const { neon } = require('@neondatabase/serverless');
const { enrichMerchantSeo, normalizeMerchantWebsite } = require('../api/_seo-enrichment');

const INTERNAL_TEST_NAMES = new Set(['Safebox', 'Best Bakery', 'Fit Tailor Shop']);

function parseArgs(argv) {
  const out = { env: 'dev', limit: 100, force: false, dryRun: false };
  for (const arg of argv.slice(2)) {
    if (arg.startsWith('--env=')) out.env = arg.split('=')[1].trim().toLowerCase();
    else if (arg.startsWith('--limit=')) out.limit = Math.max(1, parseInt(arg.split('=')[1], 10) || 100);
    else if (arg === '--force') out.force = true;
    else if (arg === '--dry-run') out.dryRun = true;
  }
  return out;
}

async function main() {
  const args = parseArgs(process.argv);
  const envFile = args.env === 'prod' ? '../.env.production' : '../.env';
  dotenv.config({ path: path.resolve(__dirname, envFile) });

  const dbUrl = process.env.DATABASE_URL || '';
  if (!dbUrl) throw new Error(`DATABASE_URL missing in ${envFile}`);
  if (args.env === 'dev' && !dbUrl.includes('ep-bold-night')) {
    throw new Error('SAFETY STOP: --env=dev must point to ep-bold-night');
  }
  if (args.env === 'prod' && !dbUrl.includes('ep-weathered-block')) {
    throw new Error('SAFETY STOP: --env=prod must point to ep-weathered-block');
  }

  const sql = neon(dbUrl);
  const rows = await sql`
    SELECT m.id, m.business_name, m.business_category, m.website, m.is_hidden, m.is_presetup,
           m.seo_enrichment_status, m.seo_niche_headline, l.city
    FROM "Merchant" m
    LEFT JOIN "MerchantLocation" l ON l.merchant_id = m.id AND l.is_active = true
    WHERE m.business_name != '[Deleted]'
      AND COALESCE(m.application_status, 'approved') != 'declined'
      AND COALESCE(m.billing_status, '') NOT IN ('deleted', 'cancelled')
      AND m.website IS NOT NULL
      AND TRIM(m.website) != ''
    ORDER BY m.is_hidden ASC, m.created_at DESC
    LIMIT ${args.limit}
  `;

  const eligible = rows.filter(r => {
    if (INTERNAL_TEST_NAMES.has(String(r.business_name || '').trim())) return false;
    if (!normalizeMerchantWebsite(r.website)) return false;
    if (!args.force && r.seo_enrichment_status === 'enriched') return false;
    return true;
  });

  console.log(`\n🌐 SEO Backfill [${args.env.toUpperCase()}] — ${eligible.length} eligible stores (of ${rows.length} scanned with websites)${args.dryRun ? ' [DRY RUN]' : ''}\n`);

  const summary = { enriched: 0, fallback: 0, skipped: 0, cached: 0 };
  for (const r of eligible) {
    if (args.dryRun) {
      console.log(`  [DRY RUN] ${r.business_name} (${r.is_hidden ? 'HIDDEN' : 'VISIBLE'}${r.is_presetup ? ', Pre-Setup' : ''}) -> ${normalizeMerchantWebsite(r.website)}`);
      continue;
    }
    const res = await enrichMerchantSeo(sql, r.id, { force: args.force, timeoutMs: 11000 });
    summary[res.status] = (summary[res.status] || 0) + 1;
    const tag = res.status === 'enriched' ? '✅' : (res.status === 'fallback' ? '🟡' : '⚪');
    console.log(`  ${tag} ${r.business_name} [${r.is_hidden ? 'HIDDEN' : 'LIVE'}] -> ${res.status}` +
      (res.niche_headline ? ` | "${res.niche_headline}" (${(res.services || []).slice(0, 4).join(', ')})` : ` (${res.reason || ''})`));
    await new Promise(resolve => setTimeout(resolve, 650));
  }

  console.log('\n📊 Summary:', summary);
}

main().catch(err => {
  console.error('❌ Backfill error:', err);
  process.exit(1);
});
