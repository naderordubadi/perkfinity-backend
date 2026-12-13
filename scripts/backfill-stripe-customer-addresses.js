#!/usr/bin/env node
/**
 * SB 122 Readiness — Backfill Missing Stripe Customer Addresses from Neon DB
 *
 * SAFE BY DEFAULT: Runs in --dry-run mode unless --execute is explicitly passed.
 *
 * Usage:
 *   node backfill-stripe-customer-addresses.js                 # Dry-run preview
 *   node backfill-stripe-customer-addresses.js --execute       # Update Stripe customers missing address
 *   node backfill-stripe-customer-addresses.js --execute --overwrite
 *
 * Environment required:
 *   DATABASE_URL (Neon PostgreSQL)
 *   STRIPE_SECRET_KEY (Live or Test Stripe key)
 */

'use strict';

const path = require('path');
const PROD = process.argv.includes('--prod');
require('dotenv').config({ path: path.resolve(__dirname, PROD ? '../.env.production' : '../.env') });
const { neon } = require('@neondatabase/serverless');
const Stripe = require('stripe');

const EXECUTE = process.argv.includes('--execute');
const OVERWRITE = process.argv.includes('--overwrite');

function cleanStr(v) {
  return v === null || v === undefined ? '' : String(v).trim();
}

function buildAddress(row) {
  const line1 = cleanStr(row.billing_address) || cleanStr(row.loc_address);
  const line2 = cleanStr(row.loc_suite);
  const city = cleanStr(row.billing_city) || cleanStr(row.loc_city);
  const state = (cleanStr(row.billing_state) || cleanStr(row.loc_state)).toUpperCase();
  const postal_code = cleanStr(row.billing_postal_code) || cleanStr(row.loc_postal_code);
  const country = (cleanStr(row.loc_country) || 'US').toUpperCase();

  if (!postal_code && (!line1 || !city || !state)) return null;

  const addr = { country };
  if (line1) addr.line1 = line1;
  if (line2) addr.line2 = line2;
  if (city) addr.city = city;
  if (state) addr.state = state;
  if (postal_code) addr.postal_code = postal_code;
  return addr;
}

async function main() {
  if (!process.env.DATABASE_URL) {
    console.error('ERROR: DATABASE_URL is not set.');
    process.exit(1);
  }
  if (!process.env.STRIPE_SECRET_KEY) {
    console.error('ERROR: STRIPE_SECRET_KEY is not set.');
    process.exit(1);
  }

  const sql = neon(process.env.DATABASE_URL);
  const stripe = new Stripe(process.env.STRIPE_SECRET_KEY);

  console.log(`\n[SB 122 Address Backfill] Mode: ${EXECUTE ? 'LIVE EXECUTE' : 'DRY-RUN (no writes)'}${OVERWRITE ? ' (--overwrite)' : ''}\n`);

  const merchants = await sql`
    SELECT
      m.id,
      m.business_name,
      m.stripe_customer_id,
      m.billing_status,
      m.billing_address,
      m.billing_city,
      m.billing_state,
      m.billing_postal_code,
      loc.address AS loc_address,
      loc.suite AS loc_suite,
      loc.city AS loc_city,
      loc.state AS loc_state,
      loc.postal_code AS loc_postal_code,
      loc.country AS loc_country
    FROM "Merchant" m
    LEFT JOIN LATERAL (
      SELECT ml.address, ml.suite, ml.city, ml.state, ml.postal_code, ml.country
      FROM "MerchantLocation" ml
      WHERE ml.merchant_id = m.id
      ORDER BY ml.is_active DESC, ml.created_at ASC
      LIMIT 1
    ) loc ON true
    WHERE m.stripe_customer_id IS NOT NULL
      AND m.stripe_customer_id <> ''
      AND COALESCE(m.billing_status, '') <> 'deleted'
    ORDER BY m.created_at ASC
  `;

  let updated = 0;
  let skippedExisting = 0;
  let skippedNoDbAddr = 0;
  let errors = 0;

  for (const m of merchants) {
    const dbAddr = buildAddress(m);
    if (!dbAddr) {
      skippedNoDbAddr++;
      console.log(`⚠️  SKIP [No DB Address] ${m.business_name} (${m.id}) -> ${m.stripe_customer_id}`);
      continue;
    }

    try {
      const cust = await stripe.customers.retrieve(m.stripe_customer_id);
      if (cust.deleted) {
        console.log(`⚠️  SKIP [Deleted in Stripe] ${m.business_name} (${m.stripe_customer_id})`);
        continue;
      }

      const hasStripePostal = Boolean(cust.address && cleanStr(cust.address.postal_code));
      if (hasStripePostal && !OVERWRITE) {
        skippedExisting++;
        console.log(`✓  SKIP [Already Has Stripe Address] ${m.business_name} -> ${cust.address.postal_code} ${cust.address.state || ''}`);
        continue;
      }

      if (EXECUTE) {
        await stripe.customers.update(m.stripe_customer_id, { address: dbAddr });
        // Respect Stripe API burst limits cleanly
        await new Promise((r) => setTimeout(r, 120));
      }

      updated++;
      console.log(
        `${EXECUTE ? '✅ UPDATED' : '📝 WOULD UPDATE'} ${m.business_name} (${m.stripe_customer_id}) -> ` +
        `${dbAddr.line1 || ''}, ${dbAddr.city || ''}, ${dbAddr.state || ''} ${dbAddr.postal_code || ''} (${dbAddr.country})`
      );
    } catch (err) {
      errors++;
      console.error(`❌ ERROR ${m.business_name} (${m.stripe_customer_id}): ${err.message}`);
    }
  }

  console.log('\n──────────────────────────────────────────────────');
  console.log(`Total with stripe_customer_id : ${merchants.length}`);
  console.log(`${EXECUTE ? 'Updated' : 'Would update'}                : ${updated}`);
  console.log(`Skipped (already in Stripe)   : ${skippedExisting}`);
  console.log(`Skipped (missing in DB)       : ${skippedNoDbAddr}`);
  console.log(`Errors                        : ${errors}`);
  console.log('──────────────────────────────────────────────────\n');
}

main().catch((err) => {
  console.error('Fatal error:', err);
  process.exit(1);
});
