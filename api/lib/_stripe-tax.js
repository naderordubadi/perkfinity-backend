/**
 * Perkfinity — California SB 122 / Stripe Automatic Tax Helpers
 *
 * Centralizes feature-flag gating, Stripe Tax codes, customer address sync,
 * and pre-tax / sales-tax invoice extraction across API endpoints, webhooks,
 * cron jobs, and accounting scripts.
 */

'use strict';

const SAAS_TAX_CODE = 'txcd_10103001';       // Software as a Service (SaaS) — Business Use
const SPONSOR_AD_TAX_CODE = 'txcd_20060002'; // Advertising Services (CA Exempt Standalone Ad Placement)

function cleanStr(v) {
  return v === null || v === undefined ? '' : String(v).trim();
}

/**
 * Returns true when automatic tax calculation should be passed to Stripe.
 * Precedence:
 *   1) Explicit kill-switch: STRIPE_AUTOMATIC_TAX_ENABLED === 'false' -> false
 *   2) Explicit enable:      STRIPE_AUTOMATIC_TAX_ENABLED === 'true'  -> true
 *   3) Scheduled rollout:    STRIPE_AUTOMATIC_TAX_START_AT <= nowMs  -> true
 *   4) Default live safety:  true when STRIPE_SECRET_KEY starts with 'sk_live_'
 *      (Stripe Tax's scheduled CA registration keeps Dec tax at $0 until Jan 1, 2027)
 */
function isStripeAutoTaxEnabled(nowMs = Date.now()) {
  const flag = String(process.env.STRIPE_AUTOMATIC_TAX_ENABLED || '').trim().toLowerCase();
  if (flag === 'false') {
    return false;
  }
  if (flag === 'true') {
    return true;
  }
  const startAtRaw = cleanStr(process.env.STRIPE_AUTOMATIC_TAX_START_AT);
  if (startAtRaw) {
    const startMs = Date.parse(startAtRaw);
    if (Number.isFinite(startMs) && nowMs >= startMs) {
      return true;
    }
    return false;
  }
  return String(process.env.STRIPE_SECRET_KEY || '').trim().startsWith('sk_live_');
}

/**
 * Returns Stripe Checkout Session automatic_tax options when enabled.
 * IMPORTANT: Only passes `customer_update: { address: 'auto' }` when `hasCustomer` is true,
 * because Stripe rejects Checkout Sessions with `customer_update` when only `customer_email` is set.
 */
function stripeAutoTaxCheckoutOptions({ hasCustomer = false } = {}) {
  if (!isStripeAutoTaxEnabled()) return {};
  return {
    automatic_tax: { enabled: true },
    billing_address_collection: 'required',
    ...(hasCustomer ? { customer_update: { address: 'auto' } } : {}),
  };
}

function buildAddressFromMerchantRow(row = {}) {
  if (!row || typeof row !== 'object') return null;
  const line1 = cleanStr(row.billing_address) || cleanStr(row.loc_address) || cleanStr(row.address);
  const line2 = cleanStr(row.loc_suite) || cleanStr(row.suite);
  const city = cleanStr(row.billing_city) || cleanStr(row.loc_city) || cleanStr(row.city);
  const state = (cleanStr(row.billing_state) || cleanStr(row.loc_state) || cleanStr(row.state)).toUpperCase();
  const postal_code = cleanStr(row.billing_postal_code) || cleanStr(row.loc_postal_code) || cleanStr(row.postal_code);
  const country = (cleanStr(row.loc_country) || cleanStr(row.country) || 'US').toUpperCase();

  if (!postal_code && (!line1 || !city || !state)) return null;

  const addr = { country };
  if (line1) addr.line1 = line1;
  if (line2) addr.line2 = line2;
  if (city) addr.city = city;
  if (state) addr.state = state;
  if (postal_code) addr.postal_code = postal_code;
  return addr;
}

/**
 * Ensures the Stripe customer has a valid tax location (`address.postal_code`) before
 * passing `automatic_tax: { enabled: true }` to off-session `subscriptions.create` / `invoices.create`.
 * Returns true if `automatic_tax: { enabled: true }` is safe to pass, false otherwise.
 */
async function ensureStripeCustomerTaxAddress(stripeClient, sql, merchantId, customerId) {
  if (!isStripeAutoTaxEnabled()) return false;
  if (!stripeClient || !customerId) return false;

  try {
    const cust = await stripeClient.customers.retrieve(customerId);
    if (cust && !cust.deleted && cust.address && cleanStr(cust.address.postal_code)) {
      return true;
    }

    if (!sql) return false;

    const rows = merchantId
      ? await sql`
          SELECT
            m.billing_address, m.billing_city, m.billing_state, m.billing_postal_code,
            loc.address AS loc_address, loc.suite AS loc_suite, loc.city AS loc_city,
            loc.state AS loc_state, loc.postal_code AS loc_postal_code, loc.country AS loc_country
          FROM "Merchant" m
          LEFT JOIN LATERAL (
            SELECT ml.address, ml.suite, ml.city, ml.state, ml.postal_code, ml.country
            FROM "MerchantLocation" ml
            WHERE ml.merchant_id = m.id
            ORDER BY ml.is_active DESC, ml.created_at ASC
            LIMIT 1
          ) loc ON true
          WHERE m.id = ${merchantId}
          LIMIT 1
        `
      : await sql`
          SELECT
            m.billing_address, m.billing_city, m.billing_state, m.billing_postal_code,
            loc.address AS loc_address, loc.suite AS loc_suite, loc.city AS loc_city,
            loc.state AS loc_state, loc.postal_code AS loc_postal_code, loc.country AS loc_country
          FROM "Merchant" m
          LEFT JOIN LATERAL (
            SELECT ml.address, ml.suite, ml.city, ml.state, ml.postal_code, ml.country
            FROM "MerchantLocation" ml
            WHERE ml.merchant_id = m.id
            ORDER BY ml.is_active DESC, ml.created_at ASC
            LIMIT 1
          ) loc ON true
          WHERE m.stripe_customer_id = ${customerId}
          LIMIT 1
        `;

    const dbAddr = rows && rows[0] ? buildAddressFromMerchantRow(rows[0]) : null;
    if (!dbAddr || !dbAddr.postal_code) {
      console.warn(`[StripeTax] Customer ${customerId} (merchant ${merchantId || 'unknown'}) lacks postal_code; skipping automatic_tax on off-session call.`);
      return false;
    }

    await stripeClient.customers.update(customerId, { address: dbAddr });
    return true;
  } catch (err) {
    console.warn(`[StripeTax] Could not verify/sync address for ${customerId}:`, err.message);
    return false;
  }
}

/**
 * Extracts exact pre-tax subtotal, tax, and total paid in cents from either a Stripe Invoice
 * or a Stripe Checkout Session so "Invoice".amount_cents / subtotal_cents stay strictly pre-tax.
 */
function extractInvoiceTaxSplit(obj) {
  if (!obj || typeof obj !== 'object') {
    return { subtotalCents: 0, taxCents: 0, totalPaidCents: 0 };
  }

  const isCheckoutSession =
    obj.object === 'checkout.session' ||
    (obj.amount_paid === undefined && obj.total === undefined && (obj.amount_total !== undefined || obj.total_details !== undefined));

  if (isCheckoutSession) {
    const totalPaidCents = Math.max(0, Number(obj.amount_total ?? 0));
    const taxCents = Math.max(0, Number(obj.total_details?.amount_tax ?? 0));
    const rawSub = obj.amount_subtotal != null ? Number(obj.amount_subtotal) : (totalPaidCents - taxCents);
    // Keep pre-tax consistent after discounts if totalPaid - tax < amount_subtotal
    const subtotalCents = Math.max(0, totalPaidCents > 0 ? Math.min(rawSub, totalPaidCents - taxCents) : rawSub);
    return { subtotalCents, taxCents, totalPaidCents };
  }

  const totalPaidCents = Math.max(0, Number(obj.amount_paid ?? obj.total ?? 0));
  const taxFromTotalTaxes = Array.isArray(obj.total_taxes)
    ? obj.total_taxes.reduce((s, t) => s + Number(t?.amount || 0), 0)
    : null;
  const taxFromLegacyAmounts = Array.isArray(obj.total_tax_amounts)
    ? obj.total_tax_amounts.reduce((s, t) => s + Number(t?.amount || 0), 0)
    : null;

  let taxCents = 0;
  if (obj.tax != null) {
    taxCents = Math.max(0, Number(obj.tax));
  } else if (taxFromTotalTaxes != null) {
    taxCents = Math.max(0, taxFromTotalTaxes);
  } else if (taxFromLegacyAmounts != null) {
    taxCents = Math.max(0, taxFromLegacyAmounts);
  }

  const preTax =
    obj.total_excluding_tax != null
      ? Number(obj.total_excluding_tax)
      : (totalPaidCents > 0 ? (totalPaidCents - taxCents) : Number(obj.subtotal_excluding_tax ?? 0));
  const subtotalCents = Math.max(0, preTax);

  if (taxCents === 0 && obj.total_excluding_tax != null && totalPaidCents > subtotalCents) {
    taxCents = totalPaidCents - subtotalCents;
  }

  return { subtotalCents, taxCents, totalPaidCents };
}

module.exports = {
  SAAS_TAX_CODE,
  SPONSOR_AD_TAX_CODE,
  isStripeAutoTaxEnabled,
  stripeAutoTaxCheckoutOptions,
  buildAddressFromMerchantRow,
  ensureStripeCustomerTaxAddress,
  extractInvoiceTaxSplit,
};
