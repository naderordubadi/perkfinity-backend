#!/usr/bin/env node
/**
 * SB 122 Cutover — Migrate Active Pre-2027 Month-to-Month Subscriptions to Stripe Automatic Tax
 *
 * Run on Dec 31, 2026 AFTER:
 *   1) CDTFA Seller's Permit + Stripe Tax settings are configured
 *   2) backfill-stripe-customer-addresses.js --execute has populated all customer addresses
 *   3) STRIPE_AUTOMATIC_TAX_ENABLED=true and webhook/cron tax-split code is deployed
 *
 * Transition Policy (CDTFA Revised Emergency Regulations):
 *   - Monthly subscriptions renewing Jan 1, 2027+ -> ENABLE automatic_tax: { enabled: true }
 *   - Pre-2027 Annual & POUF lifetime contracts  -> SKIP (grandfathered through initial term;
 *     note: for 2026 annuals renewing on/after Jan 1, 2027, inspect `current_period_end` or set tax ahead of renewal)
 *   - Standalone Carousel / Ad Sponsorship subs  -> SKIP unless using exempt tax code txcd_20060002
 *
 * SAFE BY DEFAULT: Runs in --dry-run mode unless --execute is passed.
 */

'use strict';

const path = require('path');
const PROD = process.argv.includes('--prod');
require('dotenv').config({ path: path.resolve(__dirname, PROD ? '../.env.production' : '../.env') });
const Stripe = require('stripe');

const EXECUTE = process.argv.includes('--execute');

const SPONSOR_PRICE_IDS = new Set(
  [
    process.env.STRIPE_SPONSOR_WEB_PRICE_ID,
    process.env.STRIPE_SPONSOR_APP_PRICE_ID,
    process.env.STRIPE_SPONSOR_BUNDLE_PRICE_ID,
    process.env.STRIPE_SPONSOR_FULLPAGE_PRICE_ID,
  ].filter(Boolean)
);

const SPONSOR_PRODUCT_IDS = new Set([
  'prod_V0mYWQ795c6Lz7', // Perkfinity VIP Full Page Takeover
  'prod_UtPnU9oyUt94pz', // Web Carousel Sponsorship
  'prod_UtPngqY8P5v1Fy', // App Home Carousel
  'prod_Uu6uquYHcCGuhh', // Everywhere Bundle
]);

async function main() {
  if (!process.env.STRIPE_SECRET_KEY) {
    console.error('ERROR: STRIPE_SECRET_KEY is not set.');
    process.exit(1);
  }

  const stripe = new Stripe(process.env.STRIPE_SECRET_KEY);
  console.log(`\n[SB 122 Subscription Migration] Mode: ${EXECUTE ? 'LIVE EXECUTE' : 'DRY-RUN (no writes)'}\n`);

  // Pre-load product tax codes so we stay within Stripe's 4-level expand limit
  const productTaxCodeById = new Map();
  for await (const prod of stripe.products.list({ limit: 100 })) {
    if (prod?.id) productTaxCodeById.set(prod.id, prod.tax_code || null);
  }

  let enabledCount = 0;
  let alreadyTaxed = 0;
  let skippedAnnualGrandfathered = 0;
  let skippedSponsor = 0;
  let skippedNoAddress = 0;
  let errors = 0;

  for await (const sub of stripe.subscriptions.list({
    status: 'active',
    limit: 100,
    expand: ['data.customer'],
  })) {
    const cust = sub.customer && typeof sub.customer === 'object' ? sub.customer : null;
    const custLabel = cust ? `${cust.name || cust.email || cust.id} (${cust.id})` : String(sub.customer);

    if (sub.automatic_tax?.enabled) {
      alreadyTaxed++;
      console.log(`✓  ALREADY ENABLED: ${sub.id} | ${custLabel}`);
      continue;
    }

    const items = sub.items?.data || [];
    const priceIds = items.map((i) => i.price?.id).filter(Boolean);
    const productIds = items
      .map((i) => (typeof i.price?.product === 'string' ? i.price.product : i.price?.product?.id))
      .filter(Boolean);
    const intervals = items.map((i) => i.price?.recurring?.interval).filter(Boolean);

    const isSponsor =
      sub.metadata?.is_sponsor_purchase === 'true' ||
      priceIds.some((id) => SPONSOR_PRICE_IDS.has(id)) ||
      productIds.some((id) => SPONSOR_PRODUCT_IDS.has(id)) ||
      productIds.some((id) => productTaxCodeById.get(id) === 'txcd_20060002');

    if (isSponsor) {
      skippedSponsor++;
      console.log(`⏭️  SKIP [Sponsor Ad Subscription]: ${sub.id} | ${custLabel}`);
      continue;
    }

    const isAnnual =
      intervals.includes('year') ||
      String(sub.metadata?.billing_cycle || '').toLowerCase() === 'annual' ||
      String(sub.metadata?.billing_cycle || '').toLowerCase() === 'lifetime';

    if (isAnnual) {
      skippedAnnualGrandfathered++;
      console.log(`⏭️  SKIP [Pre-2027 Annual/Lifetime Grandfathered]: ${sub.id} | ${custLabel}`);
      continue;
    }

    const hasPostal = Boolean(cust?.address?.postal_code);
    if (!hasPostal) {
      skippedNoAddress++;
      console.warn(`⚠️  SKIP [Missing Customer Address - Run Backfill First]: ${sub.id} | ${custLabel}`);
      continue;
    }

    try {
      if (EXECUTE) {
        await stripe.subscriptions.update(sub.id, {
          automatic_tax: { enabled: true },
        });
        await new Promise((r) => setTimeout(r, 120));
      }
      enabledCount++;
      console.log(`${EXECUTE ? '✅ ENABLED TAX' : '📝 WOULD ENABLE TAX'}: ${sub.id} | ${custLabel} (${cust.address.state || ''} ${cust.address.postal_code})`);
    } catch (err) {
      errors++;
      console.error(`❌ ERROR ${sub.id} (${custLabel}): ${err.message}`);
    }
  }

  console.log('\n──────────────────────────────────────────────────');
  console.log(`${EXECUTE ? 'Enabled automatic_tax' : 'Would enable automatic_tax'} : ${enabledCount}`);
  console.log(`Already enabled               : ${alreadyTaxed}`);
  console.log(`Skipped (Annual/Grandfathered): ${skippedAnnualGrandfathered}`);
  console.log(`Skipped (Sponsor Ads)         : ${skippedSponsor}`);
  console.log(`Skipped (Missing Address)     : ${skippedNoAddress}`);
  console.log(`Errors                        : ${errors}`);
  console.log('──────────────────────────────────────────────────\n');
}

main().catch((err) => {
  console.error('Fatal error:', err);
  process.exit(1);
});
