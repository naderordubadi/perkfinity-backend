#!/usr/bin/env node
/**
 * MPB Task 5 — Live Stripe Production (`2026-03-25.dahlia` / `stripe@21.0.1`) Regression Suite
 * Verifies all 6 Live-Stripe vs. Sandbox edge cases uncovered during the production Stripe audit:
 *  1. Dahlia `subscription.current_period_end === null` (`items.data[0].current_period_end` only) & unexpanded fallback
 *     never produce `NULL` or `RangeError: Invalid time value` across confirm-reactivation, confirm-checkout, webhooks, and cron.
 *  2. Checkout metadata key normalization (`to_cycle` <-> `billing_cycle`, `to_tier` <-> `tier`).
 *  3. `customer.subscription.updated` ignores sponsorship add-on cancellations (`cancel_at_period_end = true` on Web/App/Bundle/Full-Page)
 *     so the merchant's primary platform subscription is NEVER erroneously flipped to `pending_cancellation`.
 *  4. Full-Page Takeover sponsorship (`fullpage` / `STRIPE_SPONSOR_FULLPAGE_PRICE_ID` / `stripe_fullpage_sponsor_subscription_id`)
 *     is handled across `checkout.session.completed`, `invoice.payment_succeeded` (revenue_type = 'sponsorship'), and
 *     `customer.subscription.deleted` (never full-blocking a Free-Trial / POUF / FFL store whose `stripe_subscription_id` is null).
 *  5. `backend/api/cron/enforce-cancellations.js` calls `stripeClient.customers.del(...)` (valid in `stripe@21.0.1`, where `.delete` is undefined).
 *  6. `POST /api/v1/stripe/confirm-checkout` enforces `session.metadata.merchant_id` ownership, stamps Pre-Setup `is_claimed`, and reactivates expired `initial` campaigns.
 */

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { Readable } = require('stream');

const indexSrc = fs.readFileSync(path.resolve(__dirname, '../api/index.js'), 'utf8');
const webhookSrc = fs.readFileSync(path.resolve(__dirname, '../api/webhooks/stripe.js'), 'utf8');
const cancelCronSrc = fs.readFileSync(path.resolve(__dirname, '../api/cron/enforce-cancellations.js'), 'utf8');
const trialCronSrc = fs.readFileSync(path.resolve(__dirname, '../api/cron/enforce-trials.js'), 'utf8');
const Stripe = require('stripe');

let passed = 0;
async function check(name, fn) {
  await fn();
  passed++;
  console.log(`  ✓ ${name}`);
}

// Helper to invoke api/webhooks/stripe.js with mocked Stripe + Neon SQL
async function invokeWebhookWithMocks({ eventPayload, dbMerchant, subLookupMap = {}, envOverrides = {} }) {
  const neonPath = require.resolve('@neondatabase/serverless');
  const stripePath = require.resolve('stripe');
  const webhookPath = path.resolve(__dirname, '../api/webhooks/stripe.js');

  const origNeon = require.cache[neonPath];
  const origStripe = require.cache[stripePath];
  const origEnv = { ...process.env };

  const executedQueries = [];
  const state = { merchant: { ...dbMerchant }, invoices: [], campaignReactivated: false, campaignExpired: false };

  const mockSql = async (strings, ...values) => {
    const q = strings.join('$?').replace(/\s+/g, ' ').trim();
    executedQueries.push({ q, values });

    if (q.includes('FROM "Merchant"') && q.includes('WHERE stripe_customer_id =')) {
      return state.merchant && state.merchant.stripe_customer_id === values[0] ? [{ ...state.merchant }] : [];
    }
    if (q.includes('SELECT subscription_tier, billing_cycle FROM "Merchant"')) {
      return state.merchant ? [{ subscription_tier: state.merchant.subscription_tier, billing_cycle: state.merchant.billing_cycle }] : [];
    }
    if (q.includes('SET billing_status = \'pending_cancellation\'')) {
      state.merchant.billing_status = 'pending_cancellation';
      return [];
    }
    if (q.includes('SET is_fullpage_sponsored = true')) {
      state.merchant.is_fullpage_sponsored = true;
      state.merchant.fullpage_sponsored_until = values[0];
      state.merchant.stripe_fullpage_sponsor_subscription_id = state.merchant.stripe_fullpage_sponsor_subscription_id || values[1];
      return [];
    }
    if (q.includes('SET is_fullpage_sponsored = false')) {
      state.merchant.is_fullpage_sponsored = false;
      state.merchant.fullpage_sponsored_until = null;
      state.merchant.stripe_fullpage_sponsor_subscription_id = null;
      return [];
    }
    if (q.includes('SET billing_status = \'cancelled\'') && q.includes('account_blocked = true')) {
      state.merchant.billing_status = 'cancelled';
      state.merchant.account_blocked = true;
      state.merchant.is_hidden = true;
      state.merchant.stripe_subscription_id = null;
      return [];
    }
    if (q.includes('SET subscription_tier =') && q.includes('billing_cycle =')) {
      state.merchant.subscription_tier = values[0];
      state.merchant.billing_cycle = values[1];
      state.merchant.next_billing_date = values[5];
      state.merchant.billing_status = 'active';
      state.merchant.is_claimed = true;
      return [];
    }
    if (q.includes('INSERT INTO "Invoice"')) {
      state.invoices.push({ stripe_invoice_id: values[1], amount_cents: values[2], revenue_type: values[7] });
      return [];
    }
    if (q.includes('UPDATE "Campaign"') && q.includes("SET status = 'expired'")) {
      state.campaignExpired = true;
      return [];
    }
    if (q.includes('UPDATE "Campaign"') && q.includes("SET status = 'active'")) {
      state.campaignReactivated = true;
      return [];
    }
    return [];
  };

  const mockStripeFactory = () => ({
    subscriptions: {
      async retrieve(id) {
        if (subLookupMap[id]) return subLookupMap[id];
        throw new Error(`No mock sub ${id}`);
      }
    },
    customers: { async update() { return {}; } },
    webhooks: { constructEvent() { throw new Error('Should not be called without secret'); } }
  });

  process.env.STRIPE_SECRET_KEY = 'sk_test_mock_dahlia';
  process.env.DATABASE_URL = 'postgres://mock';
  delete process.env.STRIPE_WEBHOOK_SECRET;
  delete process.env.STRIPE_CONNECT_WEBHOOK_SECRET;
  Object.assign(process.env, envOverrides);

  require.cache[neonPath] = { id: neonPath, filename: neonPath, loaded: true, exports: { neon: () => mockSql } };
  require.cache[stripePath] = { id: stripePath, filename: stripePath, loaded: true, exports: mockStripeFactory };
  delete require.cache[webhookPath];

  try {
    const handler = require(webhookPath);
    const bodyBuf = Buffer.from(JSON.stringify(eventPayload), 'utf8');
    const req = Readable.from([bodyBuf]);
    req.method = 'POST';
    req.headers = { 'content-type': 'application/json' };
    let resCode = 200;
    let resJson = null;
    const res = {
      setHeader() {},
      status(c) {
        resCode = c;
        return { json(j) { resJson = j; }, end() {} };
      }
    };
    await handler(req, res);
    return { status: resCode, body: resJson, state, executedQueries };
  } finally {
    if (origNeon) require.cache[neonPath] = origNeon;
    if (origStripe) require.cache[stripePath] = origStripe;
    delete require.cache[webhookPath];
    for (const k of Object.keys(process.env)) {
      if (!(k in origEnv)) delete process.env[k];
    }
    Object.assign(process.env, origEnv);
  }
}

(async () => {
  console.log('\n🧪 Running MPB Task 5 — Live Stripe Production (2026-03-25.dahlia) Regression Suite\n');

  await check('1. SDK verification: stripe@21.0.1 defines customers.del (not customers.delete) and enforce-cancellations.js uses .del', () => {
    const s = new Stripe('sk_test_dummy');
    assert.strictEqual(typeof s.customers.del, 'function');
    assert.strictEqual(typeof s.customers.delete, 'undefined');
    assert(cancelCronSrc.includes('await stripeClient.customers.del(staleMerchant.stripe_customer_id);'), 'enforce-cancellations.js must call stripeClient.customers.del');
    assert(!cancelCronSrc.includes('customers.delete('), 'enforce-cancellations.js must not call undefined customers.delete');
  });

  await check('2. Dahlia period-end helper handles top-level null, items.data[0].current_period_end, AND unexpanded items without Invalid Date', async () => {
    assert(indexSrc.includes('function resolveStripeSubscriptionPeriodEnd(sub, billingCycle = \'monthly\')'));
    assert(webhookSrc.includes('function resolveStripeSubscriptionPeriodEnd(sub, billingCycle = \'monthly\')'));
    assert(!indexSrc.includes('new Date((subscription.current_period_end || subscription.items?.data?.[0]?.current_period_end) * 1000)'), 'No unguarded NaN Date math left in index.js');
    assert(!webhookSrc.includes('new Date((subscription.current_period_end || subscription.items?.data?.[0]?.current_period_end) * 1000)'), 'No unguarded NaN Date math left in stripe.js');
    assert(trialCronSrc.includes('Number.isFinite(rawPeriodSec) && rawPeriodSec > 0'));

    // Simulate checkout.session.completed where Dahlia subscription has top-level current_period_end: null AND metadata uses to_cycle: 'annual'
    const itemEndUnix = Math.floor(Date.now() / 1000) + 365 * 86400;
    const out = await invokeWebhookWithMocks({
      dbMerchant: {
        id: 'm-dahlia-1',
        stripe_customer_id: 'cus_dahlia_1',
        subscription_tier: 'presetup_50',
        billing_cycle: 'monthly',
        billing_status: 'none',
        is_presetup: true,
        is_claimed: false
      },
      subLookupMap: {
        sub_dahlia_1: {
          id: 'sub_dahlia_1',
          current_period_end: null, // Real 2026-03-25.dahlia shape!
          items: { data: [{ current_period_end: itemEndUnix, price: { id: 'price_starter_annual' } }] }
        }
      },
      eventPayload: {
        type: 'checkout.session.completed',
        data: {
          object: {
            id: 'cs_live_dahlia_1',
            mode: 'subscription',
            customer: 'cus_dahlia_1',
            subscription: 'sub_dahlia_1',
            metadata: { merchant_id: 'm-dahlia-1', to_tier: 'online_starter', to_cycle: 'annual' }
          }
        }
      }
    });
    assert.strictEqual(out.status, 200);
    assert.strictEqual(out.state.merchant.subscription_tier, 'online_starter');
    assert.strictEqual(out.state.merchant.billing_cycle, 'annual', 'to_cycle metadata fallback must update billing_cycle to annual');
    assert(out.state.merchant.next_billing_date instanceof Date && !Number.isNaN(out.state.merchant.next_billing_date.getTime()));
    assert.strictEqual(Math.floor(out.state.merchant.next_billing_date.getTime() / 1000), itemEndUnix);
  });

  await check('3. Canceling a sponsorship add-on (customer.subscription.updated) NEVER marks the merchant primary subscription pending_cancellation', async () => {
    const baseMerchant = {
      id: 'm-spons-upd',
      business_name: 'Laguna Bistro',
      stripe_customer_id: 'cus_spons_1',
      stripe_subscription_id: 'sub_main_starter',
      stripe_web_sponsor_subscription_id: 'sub_web_addon',
      billing_status: 'active'
    };

    // 3A. Canceling Web Carousel add-on -> main store stays 'active'
    const resAddon = await invokeWebhookWithMocks({
      dbMerchant: baseMerchant,
      eventPayload: {
        type: 'customer.subscription.updated',
        data: {
          object: {
            id: 'sub_web_addon',
            customer: 'cus_spons_1',
            cancel_at_period_end: true,
            cancel_at: Math.floor(Date.now() / 1000) + 864000
          }
        }
      }
    });
    assert.strictEqual(resAddon.status, 200);
    assert.strictEqual(resAddon.state.merchant.billing_status, 'active', 'Sponsorship add-on cancel_at_period_end must NOT mark primary store pending_cancellation');

    // 3B. Canceling primary subscription -> main store flips to 'pending_cancellation'
    const resMain = await invokeWebhookWithMocks({
      dbMerchant: baseMerchant,
      eventPayload: {
        type: 'customer.subscription.updated',
        data: {
          object: {
            id: 'sub_main_starter',
            customer: 'cus_spons_1',
            cancel_at_period_end: true,
            cancel_at: Math.floor(Date.now() / 1000) + 864000
          }
        }
      }
    });
    assert.strictEqual(resMain.status, 200);
    assert.strictEqual(resMain.state.merchant.billing_status, 'pending_cancellation', 'Primary subscription cancel_at_period_end must mark pending_cancellation');
  });

  await check('4. Full-Page Takeover sponsorship renews as sponsorship revenue on Dahlia invoice (top-level subscription: null) and deletes cleanly without blocking trial/POUF stores', async () => {
    const nextMonthUnix = Math.floor(Date.now() / 1000) + 30 * 86400;
    const trialMerchantWithFullpage = {
      id: 'm-fullpage-trial',
      business_name: 'Mission Viejo Spa',
      stripe_customer_id: 'cus_fp_1',
      stripe_subscription_id: null, // Free trial or POUF store (no recurring platform sub!)
      stripe_fullpage_sponsor_subscription_id: 'sub_fp_takeover_1',
      billing_status: 'trial',
      account_blocked: false,
      is_fullpage_sponsored: true,
      fullpage_sponsored_until: new Date().toISOString()
    };

    // 4A. Month-2 Dahlia renewal invoice (invoice.subscription is null, parent.subscription_details.subscription has sub ID)
    const renewOut = await invokeWebhookWithMocks({
      dbMerchant: trialMerchantWithFullpage,
      envOverrides: { STRIPE_SPONSOR_FULLPAGE_PRICE_ID: 'price_fullpage_live_9999' },
      subLookupMap: {
        sub_fp_takeover_1: {
          id: 'sub_fp_takeover_1',
          current_period_end: null,
          items: { data: [{ current_period_end: nextMonthUnix, price: { id: 'price_fullpage_live_9999' } }] }
        }
      },
      eventPayload: {
        type: 'invoice.payment_succeeded',
        data: {
          object: {
            id: 'in_dahlia_fp_2',
            customer: 'cus_fp_1',
            subscription: null, // Real Dahlia payload!
            parent: { subscription_details: { subscription: 'sub_fp_takeover_1' } },
            amount_paid: 9999,
            currency: 'usd',
            lines: { data: [{ period: { start: Math.floor(Date.now() / 1000), end: nextMonthUnix } }] }
          }
        }
      }
    });
    assert.strictEqual(renewOut.status, 200);
    assert.strictEqual(renewOut.state.invoices.length, 1);
    assert.strictEqual(renewOut.state.invoices[0].revenue_type, 'sponsorship', 'Full-Page Takeover renewal must record as sponsorship revenue, never platform');
    assert.strictEqual(Math.floor(renewOut.state.merchant.fullpage_sponsored_until.getTime() / 1000), nextMonthUnix);

    // 4B. Deleting Full-Page Takeover subscription on a store with stripe_subscription_id = null must NEVER full-block the store!
    const delOut = await invokeWebhookWithMocks({
      dbMerchant: trialMerchantWithFullpage,
      envOverrides: { STRIPE_SPONSOR_FULLPAGE_PRICE_ID: 'price_fullpage_live_9999' },
      eventPayload: {
        type: 'customer.subscription.deleted',
        data: {
          object: {
            id: 'sub_fp_takeover_1',
            customer: 'cus_fp_1',
            items: { data: [{ price: { id: 'price_fullpage_live_9999' } }] }
          }
        }
      }
    });
    assert.strictEqual(delOut.status, 200);
    assert.strictEqual(delOut.state.merchant.is_fullpage_sponsored, false);
    assert.strictEqual(delOut.state.merchant.stripe_fullpage_sponsor_subscription_id, null);
    assert.strictEqual(delOut.state.merchant.account_blocked, false, 'Canceling Full-Page Takeover must NEVER block the merchant store');
    assert.strictEqual(delOut.state.merchant.billing_status, 'trial');
  });

  await check('5. confirm-checkout & confirm-reactivation expand subscription.items.data, enforce session ownership, and reactivate expired initial campaigns', () => {
    const ccStart = indexSrc.indexOf("url.endsWith('/stripe/confirm-checkout')");
    const crStart = indexSrc.indexOf("url.endsWith('/stripe/confirm-reactivation')");
    const cpStart = indexSrc.indexOf("url.endsWith('/stripe/create-customer-portal')");
    assert(ccStart !== -1 && crStart !== -1 && cpStart !== -1);

    const ccSlice = indexSrc.slice(ccStart, crStart);
    const crSlice = indexSrc.slice(crStart, cpStart);

    assert(ccSlice.includes("expand: ['subscription', 'subscription.items.data', 'subscription.default_payment_method']"), 'confirm-checkout must expand subscription.items.data for Dahlia');
    assert(ccSlice.includes('session.metadata.merchant_id !== merchant_id'), 'confirm-checkout must verify session merchant_id ownership');
    assert(ccSlice.includes('resolveStripeSubscriptionPeriodEnd(sub, confirmedBillingCycle)'), 'confirm-checkout must use Dahlia-safe period end resolver');
    assert(ccSlice.includes("WHERE merchant_id = ${merchant_id} AND campaign_type = 'initial' AND status = 'expired'"), 'confirm-checkout must reactivate expired initial campaigns');

    assert(crSlice.includes("expand: ['subscription', 'subscription.items.data', 'subscription.default_payment_method']"), 'confirm-reactivation must expand subscription.items.data for Dahlia');
    assert(crSlice.includes('resolveStripeSubscriptionPeriodEnd(sub, confirmedReactivateCycle || \'monthly\')'), 'confirm-reactivation must use Dahlia-safe period end resolver');
  });

  console.log(`\n✅ All ${passed}/${passed} Live Stripe Production (2026-03-25.dahlia) checks passed!\n`);
})();
