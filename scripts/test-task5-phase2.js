#!/usr/bin/env node
/**
 * MPB Task 5 — Phase 2 Verification Suite
 * Verifies:
 *  1. Prisma schema + quoted SQL migration (require_card_on_claim DEFAULT false, claim_details_saved_at, private billing_* fields).
 *  2. Backend Pre-Setup create/edit/trial-terms routes (Require Card ON default, 60d default, 500 cap default,
 *     400 rejection when Require Card ON + blank Trial Days, and auto-complete waived claim when Require Card turned OFF).
 *  3. Public feeds (/public/local-merchants, /public/online-merchants) NEVER expose private billing_address/city/state/postal_code.
 *  4. Admin Pre-Setup modal UI defaults (Require Card checked, 60d active even when Require Card OFF, Starter 500 default,
 *     anti-accidental-FFL red warning + confirm dialog, Awaiting Card filter & badge).
 *  5. Rep Portal Awaiting Card status, Amber priority=1 top-pinning, and inline <script> syntax validation via vm.Script.
 */

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const http = require('http');

process.env.NODE_ENV = 'test';
process.env.ADMIN_SECRET = 'phase2_admin_secret';
process.env.JWT_SECRET = 'phase2_jwt_secret';

const {
  isPresetupAwaitingCard,
  computeTrialAlertState,
  sortMerchantsByTrialUrgency
} = require('../api/_trial-helpers');

const schemaSrc = fs.readFileSync(path.resolve(__dirname, '../prisma/schema.prisma'), 'utf8');
const migSrc = fs.readFileSync(path.resolve(__dirname, '../prisma/migrations/20261207_presetup_card_on_claim.sql'), 'utf8');
const indexSrc = fs.readFileSync(path.resolve(__dirname, '../api/index.js'), 'utf8');
const adminHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/admin/index.html'), 'utf8');
const repsHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/reps/index.html'), 'utf8');
const dashHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/dashboard.html'), 'utf8');

function validateHtmlInlineScripts(htmlContent, label) {
  const scriptRegex = /<script(?![^>]*\bsrc=)[^>]*>([\s\S]*?)<\/script>/gi;
  let match;
  let count = 0;
  while ((match = scriptRegex.exec(htmlContent)) !== null) {
    const code = match[1];
    if (!code.trim()) continue;
    new vm.Script(code, { filename: `${label}-script-${++count}.js` });
  }
  assert(count >= 1, `${label} must contain at least one inline script block`);
  return count;
}

let passed = 0;
async function check(name, fn) {
  await fn();
  passed++;
  console.log(`  ✓ ${name}`);
}

(async () => {
  console.log('\n🧪 Running MPB Task 5 — Phase 2 Admin Controls & Dynamic Defaults Verification Suite\n');

  await check('1. Inline JS syntax check passes cleanly across admin/index.html, reps/index.html, and dashboard.html', () => {
    const aCnt = validateHtmlInlineScripts(adminHtml, 'admin/index.html');
    const rCnt = validateHtmlInlineScripts(repsHtml, 'reps/index.html');
    const dCnt = validateHtmlInlineScripts(dashHtml, 'dashboard.html');
    assert(aCnt >= 1 && rCnt >= 1 && dCnt >= 1);
  });

  await check('2. Prisma schema & quoted SQL migration define require_card_on_claim (default false), claim_details_saved_at, and private billing_* fields', () => {
    assert(schemaSrc.includes('require_card_on_claim  Boolean   @default(false)'), 'Prisma require_card_on_claim must default to false for existing Pre-Setups');
    assert(schemaSrc.includes('claim_details_saved_at DateTime?'));
    assert(schemaSrc.includes('billing_address        String?'));
    assert(schemaSrc.includes('billing_city           String?'));
    assert(schemaSrc.includes('billing_state          String?'));
    assert(schemaSrc.includes('billing_postal_code    String?'));

    assert(migSrc.includes('ALTER TABLE "Merchant"'), 'SQL migration must quote "Merchant" table');
    assert(migSrc.includes('ADD COLUMN IF NOT EXISTS "require_card_on_claim" BOOLEAN NOT NULL DEFAULT false'));
    assert(migSrc.includes('ADD COLUMN IF NOT EXISTS "claim_details_saved_at" TIMESTAMPTZ DEFAULT NULL'));
    assert(migSrc.includes('ADD COLUMN IF NOT EXISTS "billing_postal_code" TEXT DEFAULT NULL'));
    assert(migSrc.includes('information_schema.columns'), 'SQL migration must include pre-flight verification query');
  });

  await check('3. Private billing address columns are strictly excluded from public discovery & store endpoints', () => {
    const localStart = indexSrc.indexOf("url.startsWith('/api/v1/public/local-merchants')");
    const localSlice = indexSrc.slice(localStart, localStart + 3500);
    const onlineStart = indexSrc.indexOf("url.startsWith('/api/v1/public/online-merchants')");
    const onlineSlice = indexSrc.slice(onlineStart, onlineStart + 3500);
    assert(localStart !== -1 && onlineStart !== -1);
    assert(!localSlice.includes('billing_address') && !localSlice.includes('billing_postal_code'), 'Public local-merchants feed must NEVER expose private billing address');
    assert(!onlineSlice.includes('billing_address') && !onlineSlice.includes('billing_postal_code'), 'Public online-merchants feed must NEVER expose private billing address');
  });

  await check('4. Backend Pre-Setup routes enforce Require Card + 60d/500 defaults, block accidental FFL when card required, and auto-finalize waived claims', () => {
    const createStart = indexSrc.indexOf("url === '/api/v1/admin/merchants/presetup'");
    const getStart = indexSrc.indexOf("method === 'GET' && url === '/api/v1/admin/merchants/presetup'");
    const putStart = indexSrc.indexOf("method === 'PUT' && url.startsWith('/api/v1/admin/merchants/presetup/')");
    const patchStart = indexSrc.indexOf('PATCH /api/v1/admin/merchants/:id/trial-terms');
    assert(createStart !== -1 && getStart !== -1 && putStart !== -1 && patchStart !== -1);

    const createSlice = indexSrc.slice(createStart, getStart);
    assert(createSlice.includes('toNonNegativeIntOrNull(data.trial_days)') && createSlice.includes('(requireCardOnClaim ? 0 : 60)'), 'Pre-Setup create defaults omitted trial_days to 0 (Pay Now) when card required and 60 when card waived');
    assert(createSlice.includes('if (requireCardOnClaim && trialDays === null)'), 'Pre-Setup create rejects blank trial_days when require_card_on_claim is true');
    assert(createSlice.includes('if (!requireCardOnClaim && trialDays === 0)'), 'Pre-Setup create rejects 0-day immediate billing when require_card_on_claim is false');
    assert(createSlice.includes('memberLimit = 500;'), 'Pre-Setup create defaults blank member_limit with trial_days to 500');
    assert(createSlice.includes('require_card_on_claim'), 'Pre-Setup create persists require_card_on_claim');

    const putSlice = indexSrc.slice(putStart, putStart + 6500);
    assert(putSlice.includes('const hasActivePaidPlan = Boolean(merchant.stripe_subscription_id || merchant.billing_cycle === \'lifetime\');'), 'Pre-Setup PUT detects already-paid Pre-Setups so Admin edits never overwrite paid limits or fail 0d checks');
    assert(putSlice.includes('if (requireCardOnClaim && trialDays === null)'), 'Pre-Setup PUT rejects blank trial_days when require_card_on_claim is true on unpaid Pre-Setups');
    assert(putSlice.includes('const autoFinalizeWaivedClaim = Boolean(!hasActivePaidPlan && !merchant.is_claimed && merchant.claim_details_saved_at && !requireCardOnClaim);'), 'Toggling require_card_on_claim OFF after Step 1 auto-finalizes claim');

    const patchSlice = indexSrc.slice(patchStart, createStart);
    assert(patchSlice.includes('if (m.require_card_on_claim && !m.stripe_subscription_id && nextTrialDays === null)'), 'PATCH /trial-terms also prevents clearing trial_days while require_card_on_claim is enabled');
    assert(adminHtml.includes('id="psc-days-paynow-btn"'), 'Admin Pre-Setup modal includes [0d] Pay Now preset');
  });

  await check('5. isPresetupAwaitingCard & computeTrialAlertState elevate Step 1 "Awaiting Card" stores to Amber priority=1', () => {
    const unclaimed = {
      id: 'ps-unclaimed',
      is_presetup: true,
      is_claimed: false,
      require_card_on_claim: true,
      claim_details_saved_at: null,
      stripe_payment_method_id: null,
      trial_days: 60,
      member_limit: 500
    };
    const awaitingCard = {
      ...unclaimed,
      id: 'ps-awaiting-card',
      claim_details_saved_at: new Date().toISOString()
    };
    const claimedWithCard = {
      ...awaitingCard,
      id: 'ps-claimed-card',
      is_claimed: true,
      stripe_payment_method_id: 'pm_saved_123'
    };

    assert.strictEqual(isPresetupAwaitingCard(unclaimed), false);
    assert.strictEqual(isPresetupAwaitingCard(awaitingCard), true);
    assert.strictEqual(isPresetupAwaitingCard(claimedWithCard), false);

    const alertAwaiting = computeTrialAlertState(awaitingCard);
    assert.strictEqual(alertAwaiting.priority, 1, 'Awaiting Card must elevate to Amber priority=1 for Admin & Rep follow-up');
    assert.strictEqual(alertAwaiting.reason, 'awaiting_card');

    const sorted = sortMerchantsByTrialUrgency([unclaimed, awaitingCard, claimedWithCard]);
    assert.strictEqual(sorted[0].id, 'ps-awaiting-card', 'Awaiting Card store pins above normal unclaimed/active rows');
  });

  await check('6. Admin & Rep Portal UI include Require Card toggle (default ON), 60d default even when OFF, Starter 500 default, FFL confirm, and Awaiting Card badges', () => {
    assert(adminHtml.includes('id="psc-require-card" checked onchange="onPresetupRequireCardChange()"'), 'Require Card checkbox exists and defaults checked');
    assert(adminHtml.includes('[Starter 500 (Default)]'), 'Member Limit preset shows Starter 500 Default');
    assert(adminHtml.includes('id="psc-member-limit" value="500"'), 'Member Limit input visibly defaults to 500');
    assert(adminHtml.includes('setCapPreset(500);'), 'openPresetupModal pre-selects 500 members');
    assert(adminHtml.includes('id="psc-days-paynow-btn" onclick="setTrialDaysPreset(0)" class="btn-days-preset active"'), '[0d] Pay Now button is pre-selected by default');
    assert(adminHtml.includes('id="psc-trial-days" value="0"'), 'Trial Days input defaults to 0 (Pay Now)');
    assert(adminHtml.includes('setTrialDaysPreset(0);'), 'openPresetupModal pre-selects [0d] Pay Now');
    assert(adminHtml.includes('hasPresetupDraftMerchantContent(draft)'), 'Empty sessionStorage draft never overrides fresh Pre-Setup defaults');
    assert(adminHtml.includes('else if (!reqCard && curDays === 0) {\n        setTrialDaysPreset(60);'), 'Toggling Require Card OFF automatically falls back from 0d to 60d');
    assert(adminHtml.includes('FREE-FOR-LIFE WARNING:'), 'Loud red Free-For-Life warning banner present when Require Card OFF + blank limits');
    assert(adminHtml.includes('FREE-FOR-LIFE CONFIRMATION:'), 'Explicit confirm() dialog prevents accidental Free-For-Life submit');
    assert(adminHtml.includes('<option value="awaiting_card">💳 Awaiting Card (Step 1 Done)</option>'), 'Pre-Setup status filter includes Awaiting Card');
    assert(repsHtml.includes("'AWAITING CARD'"), 'Rep Portal displays AWAITING CARD status badge');
    assert(repsHtml.includes("label: 'Step 1 Claimed — Awaiting Card'"), 'Rep Portal flags Step 1 Claimed — Awaiting Card');
  });

  console.log(`\n✅ All ${passed}/${passed} MPB Task 5 Phase 2 checks passed!\n`);
})();
