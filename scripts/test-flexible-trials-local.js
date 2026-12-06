#!/usr/bin/env node
/**
 * Local Offline Verification Suite for MPB Task 5 (formerly Task 7):
 * Flexible Free Trial System ("Free Members OR Free Days — Whichever Comes First")
 * Runs 100% locally with mocked sql / stripe / Brevo — zero network or live DB access.
 */

const assert = require('assert');
const fs = require('fs');
const path = require('path');

process.env.NODE_ENV = 'test';
process.env.STRIPE_ONLINE_STARTER_PRICE_ID = 'price_starter_test';
process.env.STRIPE_ONLINE_GROWTH_PRICE_ID = 'price_growth_test';
process.env.STRIPE_TIER1_PRICE_ID = 'price_tier1_test';

const {
  DAY_MS,
  toPositiveIntOrNull,
  getTierMemberCap,
  formatTrialTerms,
  isPresetupMerchant,
  computeTrialAlertState,
  sortMerchantsByTrialUrgency,
  shouldBlockNewMemberJoin
} = require('../api/_trial-helpers');

const { runTrialEnforcement } = require('../api/cron/enforce-trials');

let passed = 0;
async function check(name, fn) {
  await fn();
  passed++;
  console.log(`  ✓ ${name}`);
}

(async () => {
  console.log('\n🧪 Running Local Flexible Free Trial Verification Suite (Task 7)\n');

  await check('toPositiveIntOrNull & getTierMemberCap handle valid, zero, negative, and null values', () => {
    assert.strictEqual(toPositiveIntOrNull(50), 50);
    assert.strictEqual(toPositiveIntOrNull('60'), 60);
    assert.strictEqual(toPositiveIntOrNull(0), null);
    assert.strictEqual(toPositiveIntOrNull(-5), null);
    assert.strictEqual(toPositiveIntOrNull(''), null);
    assert.strictEqual(toPositiveIntOrNull(null), null);
    assert.strictEqual(getTierMemberCap('online_starter'), 500);
    assert.strictEqual(getTierMemberCap('online_growth'), 2500);
    assert.strictEqual(getTierMemberCap('online_scale'), null);
    assert.strictEqual(getTierMemberCap('free_for_life'), null);
  });

  await check('Promo modes: Members-only, Days-only, Dual ("whichever comes first"), and legacy empty', () => {
    assert.strictEqual(formatTrialTerms({ member_limit: 50 }), 'First 50 members Free');
    assert.strictEqual(formatTrialTerms({ trial_days: 60 }), 'First 60 days Free');
    assert.strictEqual(
      formatTrialTerms({ member_limit: 50, trial_days: 60 }),
      'First 50 members or 60 days Free — whichever comes first'
    );
    assert.strictEqual(
      formatTrialTerms({ billing_starts_at_member_count: 150, trial_days: 90 }),
      'First 150 members or 90 days Free — whichever comes first'
    );
    assert.strictEqual(formatTrialTerms({}), 'Standard Billing');
  });

  await check('Alert prioritization (Red=0, Amber=1, Normal=2) & top-of-list sorting', () => {
    const now = new Date('2026-12-05T12:00:00Z');
    const daysFromNow = (d) => new Date(now.getTime() + d * DAY_MS).toISOString();

    const normal = {
      id: 'm-normal',
      business_name: 'Normal Legacy',
      subscription_tier: 'online_starter',
      billing_status: 'active',
      stripe_subscription_id: 'sub_123',
      member_count: 10
    };
    const ffl = {
      id: 'm-ffl',
      business_name: 'Lifetime FFL',
      subscription_tier: 'free_for_life',
      billing_status: 'active',
      member_count: 999
    };
    const unclaimedPresetup = {
      id: 'm-unclaimed',
      business_name: 'Unclaimed Turnkey',
      is_presetup: true,
      is_claimed: false,
      member_limit: 50,
      trial_days: 60,
      trial_ends_at: null,
      member_count: 0
    };
    const amberCap = {
      id: 'm-amber-cap',
      business_name: 'Amber 80% Cap',
      is_presetup: true,
      is_claimed: true,
      member_limit: 50,
      member_count: 40
    };
    const amberDays = {
      id: 'm-amber-days',
      business_name: 'Amber 3 Days Left',
      subscription_tier: 'online_starter',
      billing_status: 'active',
      billing_starts_at_member_count: 150,
      trial_days: 30,
      trial_ends_at: daysFromNow(3),
      member_count: 5
    };
    const redPaused = {
      id: 'm-red-paused',
      business_name: 'Red Paused Cap',
      is_presetup: true,
      is_claimed: true,
      member_limit: 50,
      member_count: 50,
      trial_paused_reason: 'member_cap'
    };
    const redCardDeclined = {
      id: 'm-red-declined',
      business_name: 'Red Card Declined',
      subscription_tier: 'online_growth',
      billing_status: 'payment_failed',
      trial_paused_reason: 'payment_failed'
    };

    assert.strictEqual(computeTrialAlertState(normal, now).priority, 2);
    assert.strictEqual(computeTrialAlertState(ffl, now).priority, 2);
    assert.strictEqual(computeTrialAlertState(unclaimedPresetup, now).priority, 2);
    assert.strictEqual(computeTrialAlertState(amberCap, now).priority, 1);
    assert.strictEqual(computeTrialAlertState(amberDays, now).priority, 1);
    assert.strictEqual(computeTrialAlertState(redPaused, now).priority, 0);
    assert.strictEqual(computeTrialAlertState(redCardDeclined, now).priority, 0);

    const sorted = sortMerchantsByTrialUrgency(
      [normal, ffl, amberCap, unclaimedPresetup, redPaused, amberDays, redCardDeclined],
      now
    );
    assert.strictEqual(sorted[0].trial_alert.priority, 0);
    assert.strictEqual(sorted[1].trial_alert.priority, 0);
    assert.strictEqual(sorted[2].trial_alert.priority, 1);
    assert.strictEqual(sorted[3].trial_alert.priority, 1);
    assert.strictEqual(sorted[4].trial_alert.priority, 2);
  });

  await check('QR Join Guard: blocks NEW shoppers at cap/expiry, NEVER blocks EXISTING members', () => {
    const now = new Date('2026-12-05T12:00:00Z');
    const pausedPresetup = {
      is_presetup: true,
      member_limit: 50,
      trial_paused_reason: 'member_cap',
      subscription_tier: 'presetup_50',
      billing_status: 'active'
    };
    assert.deepStrictEqual(shouldBlockNewMemberJoin(pausedPresetup, 50, false, now), { blocked: true, reason: 'member_cap' });
    assert.deepStrictEqual(shouldBlockNewMemberJoin(pausedPresetup, 50, true, now), { blocked: false, reason: null });

    const expiredDaysPresetup = {
      is_presetup: true,
      member_limit: null,
      trial_days: 60,
      trial_ends_at: new Date(now.getTime() - 1000).toISOString(),
      subscription_tier: 'presetup_50',
      billing_status: 'active'
    };
    assert.deepStrictEqual(shouldBlockNewMemberJoin(expiredDaysPresetup, 12, false, now), { blocked: true, reason: 'trial_days_expired' });
    assert.deepStrictEqual(shouldBlockNewMemberJoin(expiredDaysPresetup, 12, true, now), { blocked: false, reason: null });

    // Unclaimed Pre-Setup (trial_ends_at = null) stays open until member cap is hit
    const unclaimedPresetup = {
      is_presetup: true,
      member_limit: 50,
      trial_days: 60,
      trial_ends_at: null,
      subscription_tier: 'presetup_50',
      billing_status: 'active'
    };
    assert.deepStrictEqual(shouldBlockNewMemberJoin(unclaimedPresetup, 10, false, now), { blocked: false, reason: null });
    assert.deepStrictEqual(shouldBlockNewMemberJoin(unclaimedPresetup, 50, false, now), { blocked: true, reason: 'member_cap' });
  });

  await check('Cron Stage 1 + Stage 2 (charge success, card decline -> SEO hide, pre-setup expiry -> SEO hide)', async () => {
    const dbCalls = [];
    const mockSql = async (strings, ...values) => {
      const q = strings.join(' ? ');
      dbCalls.push({ q, values });
      if (q.includes('trial_warning_sent_at IS NULL') && q.includes('FROM "Merchant"')) {
        return [
          {
            id: 'm-soon-1',
            business_name: 'Sunny Cafe',
            trial_days: 60,
            trial_ends_at: new Date(Date.now() + 3 * DAY_MS).toISOString(),
            billing_starts_at_member_count: 150,
            member_limit: 150,
            subscription_tier: 'online_starter',
            is_presetup: false
          }
        ];
      }
      if (q.includes('m.trial_ends_at <= NOW()') && q.includes('FROM "Merchant" m')) {
        return [
          {
            id: 'm-exp-paid-ok',
            business_name: 'Good Card Bakery',
            business_presence: 'online',
            subscription_tier: 'online_starter',
            billing_cycle: 'monthly',
            stripe_customer_id: 'cus_ok',
            stripe_payment_method_id: 'pm_ok',
            trial_days: 30,
            trial_ends_at: new Date(Date.now() - 1000).toISOString(),
            is_presetup: false,
            city: 'Irvine'
          },
          {
            id: 'm-exp-declined',
            business_name: 'Declined Card Gym',
            business_presence: 'hybrid',
            subscription_tier: 'online_growth',
            billing_cycle: 'monthly',
            stripe_customer_id: 'cus_bad',
            stripe_payment_method_id: 'pm_bad',
            trial_days: 30,
            trial_ends_at: new Date(Date.now() - 1000).toISOString(),
            is_presetup: false,
            city: 'Tustin'
          },
          {
            id: 'm-exp-presetup',
            business_name: 'Presetup Coffee',
            business_presence: 'hybrid',
            subscription_tier: 'presetup_50',
            billing_cycle: 'monthly',
            stripe_customer_id: null,
            stripe_payment_method_id: null,
            trial_days: 60,
            trial_ends_at: new Date(Date.now() - 1000).toISOString(),
            is_presetup: true,
            city: 'Irvine'
          }
        ];
      }
      if (q.includes('FROM "MerchantUser"')) return [{ email: 'owner@example.com' }];
      if (q.includes('FROM "ContractorMerchantAttribution"')) return [{ email: 'rep@example.com', full_name: 'Rep Test' }];
      return [];
    };

    const mockStripe = {
      subscriptions: {
        create: async ({ customer }) => {
          if (customer === 'cus_bad') throw new Error('Your card was declined.');
          return { id: 'sub_created_123', current_period_end: Math.floor(Date.now() / 1000) + 30 * 86400 };
        }
      }
    };

    const stats = await runTrialEnforcement(mockSql, { stripeClient: mockStripe });
    assert.deepStrictEqual(stats, {
      warnings_sent: 1,
      converted_to_paid: 1,
      paused_no_card: 1,
      payment_failed: 1
    });

    const stage1Updates = dbCalls.filter(c => c.q.includes('SET trial_warning_sent_at = NOW()'));
    assert.strictEqual(stage1Updates.length, 1, 'Stage 1 marks trial_warning_sent_at');

    const paidUpdates = dbCalls.filter(c => c.q.includes('SET billing_starts_at_member_count = NULL') && c.values.includes('m-exp-paid-ok'));
    assert.strictEqual(paidUpdates.length, 1, 'Successful Stripe upgrade converts merchant cleanly');

    const declinedUpdates = dbCalls.filter(c => c.q.includes("SET billing_status = 'payment_failed'") && c.q.includes('is_hidden = true') && c.values.includes('m-exp-declined'));
    assert.strictEqual(declinedUpdates.length, 1, 'Declined card sets payment_failed + account_blocked=true + is_hidden=true + trial_paused_reason');

    const expiredCampaigns = dbCalls.filter(c => c.q.includes('UPDATE "Campaign" SET status = \'expired\'') && c.values.includes('m-exp-declined'));
    assert.strictEqual(expiredCampaigns.length, 1, 'Declined card expires active campaigns');

    const presetupPausedUpdates = dbCalls.filter(c => c.q.includes("trial_paused_reason = 'trial_days_expired'") && c.q.includes('is_hidden = true') && c.values.includes('m-exp-presetup'));
    assert.strictEqual(presetupPausedUpdates.length, 1, 'Expired Pre-Setup hides store & sets trial_paused_reason without blocking account_blocked');
  });

  await check('backend/api/index.js structural guards: JWT before QR block, VIP preserve, stealth unhide fix', () => {
    const src = fs.readFileSync(path.resolve(__dirname, '../api/index.js'), 'utf8');
    // 1. Existing member JWT decoding precedes shouldBlockNewMemberJoin in GET /qr/resolve/:code
    const qrRouteIdx = src.indexOf('GET /api/v1/qr/resolve/:code');
    const qrBlockIdx = src.indexOf('shouldBlockNewMemberJoin(merchant', qrRouteIdx);
    const qrJwtIdx = src.indexOf('SELECT 1 FROM "MerchantMember"', qrRouteIdx);
    assert(qrRouteIdx !== -1 && qrJwtIdx !== -1 && qrBlockIdx !== -1 && qrJwtIdx < qrBlockIdx, 'QR resolve checks existing MerchantMember BEFORE calling shouldBlockNewMemberJoin');

    // 2. PATCH /admin/merchants/:id/trial-terms only un-hides when m.trial_paused_reason was actually set
    assert(src.includes('const shouldReactivatePaused = Boolean(m.trial_paused_reason && body.unpause !== false && stillWithinTerms);'), 'Stealth Pre-Setup unhide safety guard present');

    // 3. Cancel promo preserves VIP sponsorship fields (no is_web_sponsored = false in cancel-promo handler)
    const cancelPromoStart = src.indexOf('/billing/cancel-promo');
    const cancelPromoSlice = src.slice(cancelPromoStart, cancelPromoStart + 1800);
    assert(cancelPromoSlice.includes('trial_days'), 'cancel-promo clears trial_days');
    assert(!cancelPromoSlice.includes('is_web_sponsored'), 'cancel-promo preserves VIP sponsorships');

    // 4. SQL migration file exists and quotes tables properly
    const sqlMig = fs.readFileSync(path.resolve(__dirname, '../prisma/migrations/20261205_flexible_trials.sql'), 'utf8');
    assert(sqlMig.includes('ALTER TABLE "Merchant"') && sqlMig.includes('ALTER TABLE "AdminAccessCode"'));
    assert(sqlMig.includes('information_schema.columns'), 'Migration includes pre-flight information_schema verification');
  });

  await check('Regression checks: 4 Task 5 bug fixes, Neon CDN cache headers & cron co-location', () => {
    const src = fs.readFileSync(path.resolve(__dirname, '../api/index.js'), 'utf8');
    const backendVercel = JSON.parse(fs.readFileSync(path.resolve(__dirname, '../vercel.json'), 'utf8'));
    const adminHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/admin/index.html'), 'utf8');

    // Cron co-location: enforce-trials runs at 2 9 * * * alongside enforce-cancellations (0 9 * * *)
    const trialsCron = (backendVercel.crons || []).find(c => c.path === '/api/cron/enforce-trials');
    assert.strictEqual(trialsCron && trialsCron.schedule, '2 9 * * *', 'enforce-trials cron co-located at 2 9 * * *');

    // Bug 1: Admin trial editor only sends trial_ends_at when changed vs defaultValue, and backend preserves existing end date if days unchanged
    assert(adminHtml.includes("endsRaw !== (endsEl.defaultValue || '').trim()"), 'Admin Case-by-Case Trial Editor checks endsEl.defaultValue');
    assert(src.includes('nextTrialDays !== m.trial_days || !m.trial_ends_at'), 'Backend PATCH /trial-terms only recalculates trial_ends_at when days changed or missing');

    // Bug 2: GET /billing selects is_presetup & does NOT coerce null Pre-Setup member_limit to 100
    assert(src.includes('is_presetup: Boolean(merchant.is_presetup)'), 'GET /billing exposes is_presetup');
    assert(!src.includes('member_limit: merchant.member_limit || 100,'), 'GET /billing no longer coerces Pre-Setup/Days-Only null member_limit to 100');

    // Bug 3: checkAndTriggerAutoTierUpgrade unpaid Pre-Setup guard does not skip active billing_status without Stripe subscription
    assert(!src.includes("isPresetupMerchant(merchant) && !merchant.stripe_subscription_id && merchant.billing_status !== 'active'"), 'Pre-Setup auto-cap guard checks !stripe_subscription_id regardless of billing_status=active');

    // Bug 4: Approve-Demo clears trial fields & legacy /merchants/signup handles trial_days + days-only null member_limit
    const demoSlice = src.slice(src.indexOf('approve-demo'), src.indexOf('approve-demo') + 3500);
    assert(demoSlice.includes('trial_days = null') && demoSlice.includes('trial_ends_at = null'), 'approve-demo clears promo trial fields');
    const signupStart = src.indexOf("url.endsWith('/merchants/signup')");
    const signupSlice = src.slice(signupStart, signupStart + 7000);
    assert(signupStart !== -1 && signupSlice.includes('trial_days') && signupSlice.includes('trial_ends_at'), 'legacy /merchants/signup persists trial_days and trial_ends_at');

    // Neon CDN saving headers on both public merchant feeds
    const cdnMatches = src.match(/res\.setHeader\('Vercel-CDN-Cache-Control', 'public, s-maxage=300, stale-while-revalidate=3600'\)/g) || [];
    assert.strictEqual(cdnMatches.length, 2, 'Both /public/online-merchants and /public/local-merchants set Vercel-CDN-Cache-Control');
  });

  console.log(`\n✅ All ${passed}/${passed} Task 7 Flexible Free Trial checks passed!\n`);
})();
