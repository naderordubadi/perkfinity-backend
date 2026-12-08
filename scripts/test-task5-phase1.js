#!/usr/bin/env node
/**
 * MPB Task 5 — Phase 1 Verification Suite
 * Comprehensively verifies all 10 Financial, Stripe, Webhook, Cancel, Reactivate,
 * 1-Click Upgrade, Day-1 Plan Ceiling, and Option A vs. Grandfathered Legacy fixes.
 * Runs 100% locally offline in Standard Sandbox Mode with mocked SQL & Stripe.
 */

const assert = require('assert');
const fs = require('fs');
const path = require('path');

process.env.NODE_ENV = 'test';
process.env.STRIPE_ONLINE_STARTER_PRICE_ID = 'price_starter_m_test';
process.env.STRIPE_ONLINE_STARTER_ANNUAL_PRICE_ID = 'price_starter_a_test';
process.env.STRIPE_ONLINE_GROWTH_PRICE_ID = 'price_growth_m_test';
process.env.STRIPE_TIER1_PRICE_ID = 'price_tier1_m_test';

const {
  DAY_MS,
  getTierMemberCap,
  formatTrialTerms,
  computeTrialAlertState,
  shouldBlockNewMemberJoin
} = require('../api/_trial-helpers');

const { runTrialEnforcement } = require('../api/cron/enforce-trials');

const indexSrc = fs.readFileSync(path.resolve(__dirname, '../api/index.js'), 'utf8');
const webhookSrc = fs.readFileSync(path.resolve(__dirname, '../api/webhooks/stripe.js'), 'utf8');
const cronSrc = fs.readFileSync(path.resolve(__dirname, '../api/cron/enforce-trials.js'), 'utf8');
const dashboardSrc = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/dashboard.html'), 'utf8');
const signupSrc = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/signup.html'), 'utf8');
const applySrc = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/apply.html'), 'utf8');

let passed = 0;
async function check(name, fn) {
  await fn();
  passed++;
  console.log(`  ✓ ${name}`);
}

(async () => {
  console.log('\n🧪 Running MPB Task 5 — Phase 1 Financial & System Bug Fixes Verification Suite\n');

  // ── BUG 1: Strict Off-Session Payment Confirmation (error_if_incomplete + incomplete status rejection) ──
  await check('Bug 1: Automated subscriptions require error_if_incomplete and reject incomplete status', async () => {
    const createCalls = [];
    const dbCalls = [];
    const mockSql = async (strings, ...values) => {
      const q = strings.join(' ? ');
      dbCalls.push({ q, values });
      if (q.includes('trial_warning_sent_at IS NULL') && q.includes('FROM "Merchant"')) return [];
      if (q.includes('m.trial_ends_at <= NOW()') && q.includes('FROM "Merchant" m')) {
        return [{
          id: 'm-incomplete-3ds',
          business_name: '3DS Silent Fail Store',
          business_presence: 'hybrid',
          subscription_tier: 'online_starter',
          billing_cycle: 'monthly',
          stripe_customer_id: 'cus_3ds',
          stripe_payment_method_id: 'pm_3ds',
          trial_days: 60,
          trial_ends_at: new Date(Date.now() - 5000).toISOString(),
          is_presetup: true,
          city: 'Mission Viejo'
        }];
      }
      if (q.includes('FROM "MerchantUser"')) return [{ email: 'owner@3ds.com' }];
      return [];
    };
    const mockStripe = {
      subscriptions: {
        create: async (params, opts) => {
          createCalls.push({ params, opts });
          // Simulate Stripe returning status='incomplete' without throwing
          return { id: 'sub_inc_999', status: 'incomplete', current_period_end: Math.floor(Date.now() / 1000) + 86400 };
        }
      }
    };

    const stats = await runTrialEnforcement(mockSql, { stripeClient: mockStripe });
    assert.strictEqual(createCalls.length, 1);
    assert.strictEqual(createCalls[0].params.payment_behavior, 'error_if_incomplete', 'Must pass payment_behavior: error_if_incomplete');
    assert.strictEqual(stats.converted_to_paid, 0, 'Incomplete subscription MUST NOT count as converted_to_paid');
    assert.strictEqual(stats.payment_failed, 1, 'Incomplete subscription MUST route to payment_failed handler');
    const blockedUpdate = dbCalls.find(c => c.q.includes("SET billing_status = 'payment_failed'") && c.q.includes('is_hidden = true'));
    assert(blockedUpdate, 'Incomplete subscription must block & hide SEO page');

    // Verify all subscriptions.create calls in index.js also enforce error_if_incomplete
    const idxSubMatches = indexSrc.match(/subscriptions\.create\(/g) || [];
    const idxErrIncompleteMatches = indexSrc.match(/payment_behavior:\s*'error_if_incomplete'/g) || [];
    assert.strictEqual(idxErrIncompleteMatches.length, idxSubMatches.length, `All ${idxSubMatches.length} subscriptions.create calls in index.js must pass error_if_incomplete`);
  });

  // ── BUG 2: Webhook setup_intent.succeeded never downgrades active/failed/cancelled accounts to trial ──
  await check('Bug 2: setup_intent.succeeded webhook preserves active, pending_cancellation, payment_failed, and cancelled statuses', () => {
    const setupStart = webhookSrc.indexOf("case 'setup_intent.succeeded':");
    const setupSlice = webhookSrc.slice(setupStart, setupStart + 1200);
    assert(!setupSlice.includes("billing_status = 'trial',"), 'Must not unconditionally overwrite billing_status to trial');
    assert(setupSlice.includes("WHEN billing_status IS NULL OR billing_status IN ('', 'none', 'trial') THEN 'trial'"), 'Must guard billing_status update with CASE WHEN');
    assert(setupSlice.includes('ELSE billing_status'), 'Must preserve existing active/failed/cancelled billing_status');
  });

  // ── BUG 3: Authenticated off_session Card Setup Intent ──
  await check('Bug 3: POST /stripe/create-setup-intent enforces JWT owner auth and usage: off_session across all callers', () => {
    const routeStart = indexSrc.indexOf("url.endsWith('/stripe/create-setup-intent')");
    const routeEnd = indexSrc.indexOf("url.endsWith('/stripe/confirm-setup')", routeStart);
    const routeSlice = indexSrc.slice(routeStart, routeEnd);
    assert(routeSlice.includes('jwt.verify'), 'create-setup-intent must verify JWT');
    assert(routeSlice.includes('payload.merchantId !== merchantId'), 'create-setup-intent must enforce tenant merchantId match');
    assert(routeSlice.includes("usage: 'off_session'"), 'create-setup-intent must pass usage: off_session for unattended conversion');
    assert(signupSrc.includes("'Authorization': `Bearer ${setupAuthToken}`"), 'signup.html must attach Bearer JWT when calling create-setup-intent');
    assert(applySrc.includes("'Authorization':'Bearer '+currentAccessToken"), 'apply.html must attach Bearer JWT when calling create-setup-intent');
  });

  // ── BUG 4: Billing Address Metadata Saved on Stripe Customers (Jan 1, 2027 CA SB-122 Tax Readiness) ──
  await check('Bug 4: buildStripeCustomerAddress attaches billing address metadata across customer creation & setup flows', () => {
    assert(indexSrc.includes('function buildStripeCustomerAddress('), 'buildStripeCustomerAddress helper must exist');
    assert(indexSrc.includes('...(applyCustomerAddress ? { address: applyCustomerAddress } : {})'), 'apply flow passes customer address');
    assert(indexSrc.includes('...(onlineCustomerAddr ? { address: onlineCustomerAddr } : {})'), 'apply-online flow passes customer address');
    assert(indexSrc.includes('...(resolvedAddress ? { address: resolvedAddress } : {})'), 'create-setup-intent passes customer address');
    assert(indexSrc.includes('...(checkoutAddr ? { address: checkoutAddr } : {})'), 'create-checkout-session passes customer address');
  });

  // ── BUG 5: Nightly Cron Converts Card-on-File Pre-Setups (Monthly & Annual) + Option A Paused Trials + Idempotency + Rep Commission ──
  await check('Bug 5: Nightly cron converts card-on-file Pre-Setups to Starter (500), handles Annual, passes idempotencyKey, and starts Rep commission', async () => {
    const createCalls = [];
    const dbCalls = [];
    const trialEndIso = '2026-12-07T00:00:00.000Z';
    const mockSql = async (strings, ...values) => {
      const q = strings.join(' ? ');
      dbCalls.push({ q, values });
      if (q.includes('trial_warning_sent_at IS NULL') && q.includes('FROM "Merchant"')) {
        return [{
          id: 'm-ps-soon',
          business_name: 'Claimed Presetup Bistro',
          trial_days: 60,
          trial_ends_at: new Date(Date.now() + 2 * DAY_MS).toISOString(),
          member_limit: 500,
          subscription_tier: 'presetup_50',
          billing_cycle: 'annual',
          is_presetup: true,
          stripe_customer_id: 'cus_ps_1',
          stripe_payment_method_id: 'pm_ps_1'
        }];
      }
      if (q.includes('m.trial_ends_at <= NOW()') && q.includes('FROM "Merchant" m')) {
        return [{
          id: 'm-ps-exp-annual',
          business_name: 'Claimed Presetup Annual Spa',
          business_presence: 'hybrid',
          subscription_tier: 'presetup_50',
          billing_cycle: 'annual',
          stripe_customer_id: 'cus_ps_annual',
          stripe_payment_method_id: 'pm_ps_annual',
          trial_days: 60,
          trial_ends_at: trialEndIso,
          trial_paused_reason: 'member_cap', // Previously paused at Option A custom cap!
          is_presetup: true,
          city: 'Mission Viejo'
        }];
      }
      if (q.includes('FROM "MerchantUser"')) return [{ email: 'spa@example.com' }];
      if (q.includes('FROM "ContractorMerchantAttribution"')) return [{ email: 'rep@example.com', full_name: 'Jane Rep' }];
      return [];
    };
    const mockStripe = {
      subscriptions: {
        create: async (params, opts) => {
          createCalls.push({ params, opts });
          return { id: 'sub_ps_annual_1', status: 'active', current_period_end: Math.floor(Date.now() / 1000) + 365 * 86400 };
        }
      }
    };

    const stats = await runTrialEnforcement(mockSql, { stripeClient: mockStripe });
    assert.strictEqual(stats.warnings_sent, 1);
    assert.strictEqual(stats.converted_to_paid, 1, 'Card-on-file Pre-Setup MUST convert to paid instead of pausing');
    assert.strictEqual(stats.paused_no_card, 0);
    assert.strictEqual(createCalls[0].params.items[0].price, 'price_starter_a_test', 'Must bill Annual Starter price ID when billing_cycle=annual');
    assert.strictEqual(createCalls[0].opts.idempotencyKey, 'trial-exp-m-ps-exp-annual-2026-12-07', 'Must pass deterministic Stripe idempotencyKey');

    const merchantUpd = dbCalls.find(c => c.q.includes('SET billing_starts_at_member_count = NULL') && c.values.includes('m-ps-exp-annual'));
    assert(merchantUpd, 'Merchant conversion UPDATE must run');
    assert(merchantUpd.q.includes('WHERE id =  ?  AND stripe_subscription_id IS NULL'), 'Conversion UPDATE must guard stripe_subscription_id IS NULL');
    assert(merchantUpd.values.includes('online_starter'), 'presetup_50 must convert cleanly to online_starter');
    assert(merchantUpd.values.includes(500), 'Converted Starter Pre-Setup must receive 500 member_limit');

    const repCommUpd = dbCalls.find(c => c.q.includes('UPDATE "ContractorMerchantAttribution"') && c.q.includes('commission_start_date = NOW()'));
    assert(repCommUpd, 'Conversion must start Sales Rep commission_start_date');
  });

  // ── BUG 6: Unified Trial Cancellation Cleanup ──
  await check('Bug 6: Both cancel-promo and billing/cancel trial fallback hide SEO, expire campaigns, clear trial fields, preserve VIP, and ping IndexNow', () => {
    const cancelPromoStart = indexSrc.indexOf('POST /api/v1/merchants/:id/billing/cancel-promo');
    const cancelPromoEnd = indexSrc.indexOf('GET /api/v1/admin/stuck-payments', cancelPromoStart);
    assert(cancelPromoStart !== -1 && cancelPromoEnd !== -1);
    const cancelPromoSlice = indexSrc.slice(cancelPromoStart, cancelPromoEnd);
    assert(cancelPromoSlice.includes('is_hidden                      = true'), 'cancel-promo must set is_hidden = true');
    assert(cancelPromoSlice.includes('UPDATE "Campaign" SET status = \'expired\''), 'cancel-promo must expire active campaigns');
    assert(cancelPromoSlice.includes('notifyIndexNowForMerchant(sql, merchantId, { allowHidden: true })'), 'cancel-promo must notify IndexNow');
    assert(!cancelPromoSlice.includes('is_web_sponsored'), 'cancel-promo must preserve VIP sponsorships');

    const genCancelStart = indexSrc.indexOf('// ── Trial/promo: no active subscription');
    const genCancelSlice = indexSrc.slice(genCancelStart, genCancelStart + 1200);
    assert(genCancelSlice.includes('is_hidden                      = true'), 'general cancel trial branch must set is_hidden = true');
    assert(genCancelSlice.includes('billing_starts_at_member_count = NULL'), 'general cancel trial branch must clear trial fields');
    assert(genCancelSlice.includes('UPDATE "Campaign" SET status = \'expired\''), 'general cancel trial branch must expire active campaigns');
    assert(genCancelSlice.includes('notifyIndexNowForMerchant(sql, merchantId, { allowHidden: true })'), 'general cancel trial branch must notify IndexNow');
  });

  // ── BUG 7: Reactivation Un-Hides Store, Restores Welcome Campaign, & Shows Dynamic Plan/Price in Dashboard ──
  await check('Bug 7: Reactivation restores visibility + initial welcome campaign + IndexNow, and Dashboard failed-payment banner is dynamic', () => {
    const confirmReactStart = indexSrc.indexOf("url.endsWith('/stripe/confirm-reactivation')");
    const confirmReactEnd = indexSrc.indexOf('POST /api/v1/stripe/create-customer-portal', confirmReactStart);
    assert(confirmReactStart !== -1 && confirmReactEnd !== -1);
    const confirmReactSlice = indexSrc.slice(confirmReactStart, confirmReactEnd);
    assert(confirmReactSlice.includes('is_hidden                      = false'), 'confirm-reactivation must set is_hidden = false');
    assert(confirmReactSlice.includes('trial_paused_reason            = NULL'), 'confirm-reactivation must clear trial_paused_reason');
    assert(confirmReactSlice.includes("campaign_type = 'initial' AND status = 'expired'"), 'confirm-reactivation must restore initial welcome campaign');
    assert(confirmReactSlice.includes('notifyIndexNowForMerchant(sql, merchant_id)'), 'confirm-reactivation must ping IndexNow');

    const directReactStart = indexSrc.indexOf('POST /api/v1/merchants/:id/billing/reactivate');
    const directReactEnd = indexSrc.indexOf('POST /api/v1/merchants/:id/billing/sponsor', directReactStart);
    assert(directReactStart !== -1 && directReactEnd !== -1);
    const directReactSlice = indexSrc.slice(directReactStart, directReactEnd);
    assert(directReactSlice.includes('is_hidden                      = false'), 'billing/reactivate must set is_hidden = false');
    assert(directReactSlice.includes("campaign_type = 'initial' AND status = 'expired'"), 'billing/reactivate must restore initial welcome campaign');
    assert(directReactSlice.includes('notifyIndexNowForMerchant(sql, merchantId)'), 'billing/reactivate must ping IndexNow');

    assert(!dashboardSrc.includes('Click <strong>Reactivate Subscription</strong> to resume at $29.99/mo'), 'Hardcoded $29.99/mo failed-payment instruction must be removed');
    assert(dashboardSrc.includes('resume ${failPlanLabel} at ${failPriceLabel}'), 'Failed-payment instruction must show dynamic plan & price');
  });

  // ── BUG 8: 1-Click Saved-Card Early Start / Upgrade with 3DS Checkout Fallback ──
  await check('Bug 8: Saved-card trial upgrade executes 1-click direct charge (not dead code) with automatic 3DS Checkout fallback', () => {
    const upgStart = indexSrc.indexOf('POST /api/v1/merchants/:id/billing/upgrade');
    const upgEnd = indexSrc.indexOf('POST /api/v1/merchants/:id/billing/cancel-promo', upgStart);
    assert(upgStart !== -1 && upgEnd !== -1);
    const upgSlice = indexSrc.slice(upgStart, upgEnd);
    assert(
      !upgSlice.includes('!merchant.stripe_payment_method_id || !merchant.stripe_subscription_id || merchant.billing_cycle'),
      'Checkout condition must NOT include !merchant.stripe_subscription_id (which made saved-card 1-click upgrade unreachable)'
    );
    assert(
      upgSlice.includes('if (isPoufUpgrade || !merchant.stripe_customer_id || !merchant.stripe_payment_method_id || merchant.billing_cycle === \'lifetime\')'),
      'Only missing card, POUF, or lifetime goes straight to Checkout'
    );
    assert(upgSlice.includes('if (isStripeAuthRequiredError(subErr))'), '1-click upgrade must fall back to Checkout if bank demands 3D Secure');
  });

  // ── BUG 9: Day-1 Starter (500) & Growth (2,500) Ceiling Enforcement + Default 500 on Blank Pre-Setup + Campaign Activation Guard ──
  await check('Bug 9: Starter (500) & Growth (2,500) ceilings enforce during trial, blank Pre-Setup defaults to 500, and campaign activation checks capacity', () => {
    // 1. Starter trial with 500 limit blocks Member #501 even while billing_status = 'trial', allows existing member
    const starterTrial = {
      subscription_tier: 'online_starter',
      billing_status: 'trial',
      member_limit: 500,
      billing_starts_at_member_count: null,
      stripe_subscription_id: null,
      trial_days: 60,
      trial_ends_at: new Date(Date.now() + 30 * DAY_MS).toISOString()
    };
    assert.deepStrictEqual(shouldBlockNewMemberJoin(starterTrial, 499, false), { blocked: false, reason: null });
    assert.deepStrictEqual(shouldBlockNewMemberJoin(starterTrial, 500, false), { blocked: true, reason: 'paid_tier_cap' });
    assert.deepStrictEqual(shouldBlockNewMemberJoin(starterTrial, 500, true), { blocked: false, reason: null });

    // 2. Growth trial with null member_limit still enforces 2,500 Growth ceiling during trial
    const growthTrial = {
      subscription_tier: 'online_growth',
      billing_status: 'trial',
      member_limit: null,
      stripe_subscription_id: null,
      trial_days: 60
    };
    assert.deepStrictEqual(shouldBlockNewMemberJoin(growthTrial, 2499, false), { blocked: false, reason: null });
    assert.deepStrictEqual(shouldBlockNewMemberJoin(growthTrial, 2500, false), { blocked: true, reason: 'paid_tier_cap' });

    // 3. Pre-Setup creation defaults blank member_limit with trial_days to 500 (while [No Limit]+[No Limit] stays null)
    const psCreateStart = indexSrc.indexOf("method === 'POST' && url === '/api/v1/admin/merchants/presetup'");
    const psGetStart = indexSrc.indexOf("method === 'GET' && url === '/api/v1/admin/merchants/presetup'", psCreateStart);
    const psCreateSlice = indexSrc.slice(psCreateStart, psGetStart);
    assert(psCreateSlice.includes('if (!memberLimit && trialDays !== null)'), 'Pre-Setup with trial_days (>= 0) and blank member_limit defaults to 500');
    assert(psCreateSlice.includes('memberLimit = 500;'), 'Pre-Setup default memberLimit is 500');

    // 4. Campaign activation checks shouldBlockNewMemberJoin BEFORE INSERT INTO "MerchantMember"
    const actStart = indexSrc.indexOf('POST /api/v1/campaigns/:id/activate');
    const actInsertIdx = indexSrc.indexOf('INSERT INTO "MerchantMember"', actStart);
    assert(actStart !== -1 && actInsertIdx !== -1);
    const actSlice = indexSrc.slice(actStart, actInsertIdx);
    assert(actSlice.includes('shouldBlockNewMemberJoin(campaign'), 'POST /campaigns/:id/activate must enforce shouldBlockNewMemberJoin before inserting new MerchantMember');
  });

  // ── ITEM 10: Grandfathered Legacy Auto-Charge (STEMTREE) vs. Option A Pause-Only Custom Caps ──
  await check('Item 10: Grandfathered STEMTREE (billing_starts_at_member_count=25) is NOT blocked at 25 before auto-charge, while new Option A custom cap (50) pauses at 50', () => {
    // Grandfathered STEMTREE: member_limit=25, billing_starts_at_member_count=25, online_starter, trial
    const stemtree = {
      id: 'a5965cfa-292c-4bb0-b5cf-1381414ebb23',
      business_name: 'STEMTREE of Mission Viejo',
      subscription_tier: 'online_starter',
      billing_status: 'trial',
      member_limit: 25,
      billing_starts_at_member_count: 25,
      stripe_customer_id: 'cus_stemtree',
      stripe_payment_method_id: 'pm_stemtree',
      stripe_subscription_id: null,
      is_presetup: false
    };
    // Member #25 (count=24 before insert, or even count=25 if re-checked) is NOT blocked by Option A pause guard; still capped at 500 Starter ceiling
    assert.deepStrictEqual(shouldBlockNewMemberJoin(stemtree, 24, false), { blocked: false, reason: null });
    assert.deepStrictEqual(shouldBlockNewMemberJoin(stemtree, 25, false), { blocked: false, reason: null });
    assert.deepStrictEqual(shouldBlockNewMemberJoin(stemtree, 500, false), { blocked: true, reason: 'paid_tier_cap' });
    assert.strictEqual(computeTrialAlertState({ ...stemtree, member_count: 20 }).priority, 1, 'STEMTREE hits Amber at 20/25 (80%)');

    // New Option A custom cap (e.g., 50 members on Starter 60-day trial, billing_starts_at_member_count = null)
    const optionACustom50 = {
      id: 'm-opt-a-50',
      business_name: 'Option A Cafe',
      subscription_tier: 'online_starter',
      billing_status: 'trial',
      application_status: 'approved',
      member_limit: 50,
      billing_starts_at_member_count: null,
      trial_days: 60,
      trial_ends_at: new Date(Date.now() + 45 * DAY_MS).toISOString(),
      stripe_customer_id: 'cus_opt_a',
      stripe_payment_method_id: 'pm_opt_a',
      stripe_subscription_id: null,
      is_presetup: true
    };
    assert.deepStrictEqual(shouldBlockNewMemberJoin(optionACustom50, 49, false), { blocked: false, reason: null });
    assert.deepStrictEqual(shouldBlockNewMemberJoin(optionACustom50, 50, false), { blocked: true, reason: 'member_cap' });
    assert.deepStrictEqual(shouldBlockNewMemberJoin(optionACustom50, 50, true), { blocked: false, reason: null });
    assert.strictEqual(computeTrialAlertState({ ...optionACustom50, member_count: 40 }).priority, 1, 'Option A custom cap hits Amber at 40/50 (80%)');

    // Standard Days-Only Card-on-File Starter Pre-Setup (member_limit = 500, trial_days = 60) does NOT fire member_cap warning at 400/500 as a "free cap" on Pre-Setup alert
    const standardStarterPresetup = {
      ...optionACustom50,
      member_limit: 500,
      member_count: 420
    };
    assert.strictEqual(computeTrialAlertState(standardStarterPresetup).priority, 2, 'Standard 500-cap card-on-file trial only fires time warning at <=5 days');
    assert.strictEqual(
      formatTrialTerms({ member_limit: 500, trial_days: 60, subscription_tier: 'online_starter' }),
      'First 60 days Free (up to 500 members)'
    );
  });

  console.log(`\n✅ All ${passed}/${passed} MPB Task 5 Phase 1 checks passed!\n`);
})();
