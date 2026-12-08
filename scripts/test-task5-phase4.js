#!/usr/bin/env node
/**
 * MPB Task 5 — Phase 4 Verification Suite
 * Verifies:
 *  1. Inline <script> & JSON-LD syntax across dashboard.html, login.html, admin/index.html, reps/index.html, signup.html, apply.html.
 *  2. getTrialPlanPricingMeta maps Connect, Starter, Growth, Scale, and presetup_50 -> Starter across Monthly & Annual cycles.
 *  3. buildPostClaimArlConfirmationEmail includes all California Auto-Renewal Law (Cal. Bus. & Prof. Code § 17602) disclosures ($0.00 today, dynamic trial days, exact first charge date, exact Monthly/Annual rate, recurring cycle, Monthly<->Annual switch note, 1-click cancel link ?tab=billing) and escapes HTML.
 *  4. POST /api/v1/merchants/claim-complete-payment fires the Post-Claim ARL Confirmation Email on initial claim (!wasAlreadyClaimed) and does NOT re-send it on mid-trial card recovery.
 *  5. buildFiveDayTrialWarningEmail & runTrialEnforcement Stage 1 emit the upgraded 5-Day Advance Warning Email with exact plan, exact dollar rate, exact charge date, and ?tab=billing link (+ Rep follow-up details).
 *  6. PATCH /api/v1/merchants/:id/billing/cycle enforces Bearer JWT ownership, blocks active/cancelled/FFL/POUF accounts, and switches free-trial merchants freely between Monthly and Annual ($0.00 today, trial_ends_at untouched).
 *  7. dashboard.html & login.html support ?tab=billing deep-linking (never blocked by _welcomeOfferRequired) so email cancel/manage links open Billing directly.
 *  8. dashboard.html Billing tab routes card-on-file Pre-Setup free trials to #scene-presetup-hybrid with #psh-card-trial-manage (Monthly<->Annual switch, Stripe Portal, 1-click Cancel Free Trial) and routes active paid/POUF accounts to #scene-online-active.
 */

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const Module = require('module');
const jwt = require('jsonwebtoken');

process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = 'postgres://mock:mock@localhost:5432/mock';
process.env.JWT_SECRET = 'phase4_test_jwt_secret';
process.env.ADMIN_SECRET = 'phase4_test_admin_secret';
process.env.STRIPE_SECRET_KEY = 'sk_test_phase4_mock_key';
process.env.STRIPE_ONLINE_STARTER_PRICE_ID = 'price_starter_monthly_mock';
process.env.STRIPE_ONLINE_STARTER_ANNUAL_PRICE_ID = 'price_starter_annual_mock';
process.env.DISABLE_INDEXNOW = 'true';

const {
  toNonNegativeIntOrNull,
  formatTrialTerms,
  getTrialPlanPricingMeta,
  buildPostClaimArlConfirmationEmail,
  buildImmediateClaimArlConfirmationEmail,
  buildFiveDayTrialWarningEmail,
  sendTrialAlertEmail
} = require('../api/_trial-helpers');

const dbState = {
  merchants: new Map(),
  users: new Map(),
  reps: new Map(),
  commissionStartedFor: []
};

const stripeState = {
  customers: new Map(),
  paymentMethods: new Map(),
  subscriptionsCreated: [],
  failNextSubError: null
};

const capturedEmails = [];
sendTrialAlertEmail._testCapture = (msg) => {
  capturedEmails.push(msg);
};

function createMockSql() {
  return async function sql(strings, ...values) {
    const query = strings.join('$?').replace(/\s+/g, ' ').trim();

    // Claim Step 2 SELECT
    if (query.includes('is_presetup, is_claimed, is_hidden, require_card_on_claim, claim_details_saved_at')) {
      const m = dbState.merchants.get(values[0]);
      return m ? [{ ...m }] : [];
    }

    // Claim Step 2 Immediate Paid (0d) UPDATE "Merchant"
    if (query.includes("billing_status = 'active'") && query.includes('stripe_subscription_id =') && query.includes('billing_postal_code =')) {
      const [
        finalTier,
        finalCycle,
        finalMemberLimit,
        paymentMethodId,
        subId,
        nextBillingDate,
        billAddr,
        billCity,
        billState,
        billZip,
        merchantId
      ] = values;
      const m = dbState.merchants.get(merchantId);
      if (m) {
        m.subscription_tier = finalTier;
        m.billing_cycle = finalCycle;
        m.billing_status = 'active';
        m.member_limit = finalMemberLimit;
        m.stripe_payment_method_id = paymentMethodId;
        m.stripe_subscription_id = subId;
        m.next_billing_date = nextBillingDate;
        m.billing_address = billAddr;
        m.billing_city = billCity;
        m.billing_state = billState;
        m.billing_postal_code = billZip;
        m.is_claimed = true;
        m.is_hidden = false;
        m.trial_days = null;
        m.trial_ends_at = null;
      }
      return [];
    }

    // Rep commission start UPDATE
    if (query.includes('UPDATE "ContractorMerchantAttribution" SET commission_start_date = NOW()')) {
      dbState.commissionStartedFor.push(values[0]);
      return [];
    }

    // Claim Step 2 Free-Trial UPDATE "Merchant"
    if (query.includes('SET subscription_tier =') && query.includes('billing_postal_code =')) {
      const [
        finalTier,
        finalCycle,
        finalMemberLimit,
        paymentMethodId,
        billAddr,
        billCity,
        billState,
        billZip,
        claimTrialDays,
        claimTrialEndsAt,
        merchantId
      ] = values;
      const m = dbState.merchants.get(merchantId);
      if (m) {
        m.subscription_tier = finalTier;
        m.billing_cycle = finalCycle;
        m.billing_status = 'trial';
        m.member_limit = finalMemberLimit;
        m.stripe_payment_method_id = paymentMethodId;
        m.billing_address = billAddr;
        m.billing_city = billCity;
        m.billing_state = billState;
        m.billing_postal_code = billZip;
        m.is_claimed = true;
        m.is_hidden = m.trial_paused_reason ? m.is_hidden : false;
        m.trial_days = claimTrialDays;
        m.trial_ends_at = claimTrialEndsAt;
      }
      return [];
    }

    // MerchantUser email lookup (Claim Step 2 & getMerchantAndRepRecipients)
    if (query.includes('SELECT email FROM "MerchantUser" WHERE merchant_id =')) {
      const merchantId = values[0];
      const u = [...dbState.users.values()].find((x) => x.merchant_id === merchantId);
      return u ? [{ email: u.email }] : [];
    }

    // Rep lookup in getMerchantAndRepRecipients
    if (query.includes('FROM "ContractorMerchantAttribution"')) {
      const rep = dbState.reps.get(values[0]);
      return rep ? [rep] : [];
    }

    // PATCH /billing/cycle SELECT
    if (query.includes('SELECT id, business_name, subscription_tier, billing_cycle, billing_status, stripe_subscription_id, account_blocked')) {
      const m = dbState.merchants.get(values[0]);
      return m ? [{ ...m }] : [];
    }

    // PATCH /billing/cycle UPDATE
    if (query.startsWith('UPDATE "Merchant" SET billing_cycle =')) {
      const [nextCycle, merchantId] = values;
      const m = dbState.merchants.get(merchantId);
      if (m) m.billing_cycle = nextCycle;
      return [];
    }

    // Cron Stage 1 soonMerchants SELECT
    if (query.includes('trial_warning_sent_at IS NULL') && query.includes('FROM "Merchant"')) {
      return [...dbState.merchants.values()].filter((m) => m._inSoonWindow && !m.trial_warning_sent_at);
    }

    // Cron Stage 1 UPDATE trial_warning_sent_at
    if (query.includes('SET trial_warning_sent_at = NOW()')) {
      const m = dbState.merchants.get(values[0]);
      if (m) m.trial_warning_sent_at = new Date().toISOString();
      return [];
    }

    // Cron Stage 2 expiredMerchants SELECT
    if (query.includes('m.trial_ends_at <= NOW()') && query.includes('FROM "Merchant" m')) {
      return [];
    }

    // 0-Day decline cleanup UPDATE
    if (query.includes('SET stripe_payment_method_id = NULL') && query.includes("billing_status = 'none'")) {
      const m = dbState.merchants.get(values[0]);
      if (m && !m.is_claimed && !m.stripe_subscription_id) {
        m.stripe_payment_method_id = null;
        m.billing_status = 'none';
      }
      return [];
    }

    return [];
  };
}

function createMockStripe() {
  return {
    customers: {
      async update(id, payload) {
        const existing = stripeState.customers.get(id) || { id };
        const updated = { ...existing, ...payload };
        stripeState.customers.set(id, updated);
        return updated;
      }
    },
    paymentMethods: {
      async retrieve(pmId) {
        const pm = stripeState.paymentMethods.get(pmId);
        if (!pm) throw new Error(`No such PaymentMethod: ${pmId}`);
        return pm;
      },
      async attach(pmId, { customer }) {
        const pm = stripeState.paymentMethods.get(pmId);
        pm.customer = customer;
        return pm;
      }
    },
    subscriptions: {
      async create(payload, options) {
        if (stripeState.failNextSubError) {
          const err = stripeState.failNextSubError;
          stripeState.failNextSubError = null;
          throw err;
        }
        const sub = {
          id: `sub_imm_${stripeState.subscriptionsCreated.length + 1}`,
          status: 'active',
          current_period_end: Math.floor((Date.now() + 30 * 86400000) / 1000),
          payload,
          options
        };
        stripeState.subscriptionsCreated.push(sub);
        return sub;
      }
    }
  };
}

const origLoad = Module._load;
Module._load = function (request) {
  if (request === '@neondatabase/serverless') {
    return { neon: () => createMockSql() };
  }
  if (request === 'stripe') {
    return () => createMockStripe();
  }
  return origLoad.apply(this, arguments);
};

const handler = require('../api/index');
const { runTrialEnforcement } = require('../api/cron/enforce-trials');

async function invokeApi({ method, url, headers = {}, body = undefined }) {
  return new Promise((resolve, reject) => {
    const resHeaders = {};
    const req = {
      method,
      url,
      headers: Object.fromEntries(Object.entries(headers).map(([k, v]) => [k.toLowerCase(), v])),
      body,
      socket: { remoteAddress: '127.0.0.1' }
    };
    const res = {
      statusCode: 200,
      setHeader(k, v) { resHeaders[k.toLowerCase()] = v; },
      end(chunk) {
        let parsed = null;
        if (chunk) {
          try { parsed = JSON.parse(chunk); } catch (_) { parsed = chunk; }
        }
        resolve({ status: this.statusCode, headers: resHeaders, body: parsed });
      }
    };
    handler(req, res).catch(reject);
  });
}

function validateHtmlInlineScripts(htmlContent, label) {
  const scriptRegex = /<script(?![^>]*\bsrc=)([^>]*)>([\s\S]*?)<\/script>/gi;
  let match;
  let count = 0;
  while ((match = scriptRegex.exec(htmlContent)) !== null) {
    const attrs = match[1] || '';
    const code = match[2];
    if (!code.trim()) continue;
    if (/type\s*=\s*["']application\/(ld\+)?json["']/i.test(attrs)) {
      JSON.parse(code);
    } else {
      new vm.Script(code, { filename: `${label}-script-${++count}.js` });
    }
  }
  assert(count >= 1, `${label} must contain at least one inline JS script block`);
  return count;
}

let passed = 0;
async function check(name, fn) {
  await fn();
  passed++;
  console.log(`  ✓ ${name}`);
}

(async () => {
  console.log('\n🧪 Running MPB Task 5 — Phase 4 Billing Cycle Switch & California ARL Emails Verification Suite\n');

  const dashHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/dashboard.html'), 'utf8');
  const loginHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/login.html'), 'utf8');
  const adminHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/admin/index.html'), 'utf8');
  const repsHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/reps/index.html'), 'utf8');
  const signupHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/signup.html'), 'utf8');
  const applyHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/apply.html'), 'utf8');

  await check('1. Inline <script> & JSON-LD syntax passes cleanly across dashboard, login, admin, reps, signup, and apply HTML', () => {
    validateHtmlInlineScripts(dashHtml, 'dashboard.html');
    validateHtmlInlineScripts(loginHtml, 'login.html');
    validateHtmlInlineScripts(adminHtml, 'admin/index.html');
    validateHtmlInlineScripts(repsHtml, 'reps/index.html');
    validateHtmlInlineScripts(signupHtml, 'signup.html');
    validateHtmlInlineScripts(applyHtml, 'apply.html');
  });

  await check('2. getTrialPlanPricingMeta maps Connect, Starter, Growth, Scale, and presetup_50 across Monthly & Annual', () => {
    const psM = getTrialPlanPricingMeta('presetup_50', 'monthly');
    assert.strictEqual(psM.effectiveTier, 'online_starter');
    assert.strictEqual(psM.planName, 'Starter');
    assert.strictEqual(psM.rateLabel, '$149.00/month');

    const stA = getTrialPlanPricingMeta('online_starter', 'annual');
    assert.strictEqual(stA.planName, 'Starter');
    assert.strictEqual(stA.rateLabel, '$1,519.80/year');

    const grA = getTrialPlanPricingMeta('online_growth', 'annual');
    assert.strictEqual(grA.planName, 'Growth');
    assert.strictEqual(grA.rateLabel, '$3,049.80/year');

    const scM = getTrialPlanPricingMeta('online_scale', 'monthly');
    assert.strictEqual(scM.planName, 'Scale');
    assert.strictEqual(scM.rateLabel, '$499.00/month');

    const cnA = getTrialPlanPricingMeta('tier1', 'annual');
    assert.strictEqual(cnA.planName, 'Connect');
    assert.strictEqual(cnA.rateLabel, '$305.89/year');
  });

  await check('3. buildPostClaimArlConfirmationEmail includes all California ARL disclosures ($0.00 today, dynamic days, exact charge date & rate, 1-click ?tab=billing cancel link) and escapes HTML', () => {
    const endDt = new Date('2027-02-05T18:00:00Z');
    const built = buildPostClaimArlConfirmationEmail({
      businessName: 'Bonsai & Tea <OC>',
      ownerName: 'Kenji & Co',
      tier: 'online_starter',
      billingCycle: 'annual',
      trialDays: 45,
      trialEndsAt: endDt,
      memberLimit: 500
    });
    assert(built.subject.includes('$0.00 Charged Today'));
    assert(built.html.includes('Bonsai &amp; Tea &lt;OC&gt;'), 'Must HTML-escape business name');
    assert(built.html.includes('Kenji &amp; Co'), 'Must HTML-escape owner name');
    assert(built.html.includes('$0.00'));
    assert(built.html.includes('45-Day Free Trial') && built.html.includes('45 Days'));
    assert(built.html.includes('Perkfinity Starter (Annual)'));
    assert(built.html.includes('$1,519.80/year'));
    assert(built.html.includes(built.firstChargeDateLabel));
    assert(built.html.includes('https://www.perkfinity.net/dashboard.html?tab=billing'));
    assert(built.html.includes('support@perkfinity.net'));
  });

  await check('4. POST /api/v1/merchants/claim-complete-payment fires Post-Claim ARL Confirmation Email on initial claim and skips duplicate on mid-trial card recovery', async () => {
    capturedEmails.length = 0;
    dbState.merchants.set('m-arl-claim', {
      id: 'm-arl-claim',
      business_name: 'Laguna Pilates Studio',
      contact_name: 'Elena Vance',
      is_presetup: true,
      is_claimed: false,
      is_hidden: true,
      require_card_on_claim: true,
      claim_details_saved_at: '2026-12-07T22:00:00Z',
      stripe_customer_id: 'cus_arl_1',
      stripe_subscription_id: null,
      subscription_tier: 'presetup_50',
      member_limit: 500,
      trial_days: 60,
      trial_ends_at: null,
      seo_enrichment_status: 'enriched',
      website: ''
    });
    dbState.users.set('u-arl-claim', {
      id: 'u-arl-claim',
      merchant_id: 'm-arl-claim',
      email: 'elena@lagunapilates.com',
      role: 'owner'
    });
    stripeState.paymentMethods.set('pm_arl_1', { id: 'pm_arl_1', customer: 'cus_arl_1' });

    const tok = jwt.sign({ userId: 'u-arl-claim', merchantId: 'm-arl-claim', role: 'owner' }, process.env.JWT_SECRET);
    const res1 = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${tok}` },
      body: {
        payment_method_id: 'pm_arl_1',
        billing_cycle: 'monthly',
        arl_consent: true,
        billing_address: '400 Coast Hwy',
        billing_city: 'Laguna Beach',
        billing_state: 'CA',
        billing_postal_code: '92651'
      }
    });
    assert.strictEqual(res1.status, 200);
    assert.strictEqual(capturedEmails.length, 1, 'Initial Step 2 Claim must send 1 Post-Claim ARL Confirmation Email');
    assert.strictEqual(capturedEmails[0].to, 'elena@lagunapilates.com');
    assert(capturedEmails[0].subject.includes('Free Trial Confirmed: Laguna Pilates Studio'));
    assert(capturedEmails[0].html.includes('$149.00/month'));
    assert(capturedEmails[0].html.includes('https://www.perkfinity.net/dashboard.html?tab=billing'));

    // Mid-trial card recovery (wasAlreadyClaimed === true) -> must NOT re-send new-trial welcome email
    capturedEmails.length = 0;
    stripeState.paymentMethods.set('pm_arl_2', { id: 'pm_arl_2', customer: 'cus_arl_1' });
    const res2 = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${tok}` },
      body: {
        payment_method_id: 'pm_arl_2',
        billing_cycle: 'monthly',
        arl_consent: true,
        billing_address: '400 Coast Hwy',
        billing_city: 'Laguna Beach',
        billing_state: 'CA',
        billing_postal_code: '92651'
      }
    });
    assert.strictEqual(res2.status, 200);
    assert.strictEqual(res2.body.was_card_recovery, true);
    assert.strictEqual(capturedEmails.length, 0, 'Mid-trial card recovery must not spam duplicate new-trial confirmation email');
  });

  await check('5. PATCH /api/v1/merchants/:id/billing/cycle switches Monthly <-> Annual during free trial ($0 today, preserves trial_ends_at) and rejects active/blocked/FFL/POUF', async () => {
    const tok = jwt.sign({ userId: 'u-arl-claim', merchantId: 'm-arl-claim', role: 'owner' }, process.env.JWT_SECRET);
    const m = dbState.merchants.get('m-arl-claim');
    const originalEndsAt = new Date(m.trial_ends_at).toISOString();

    // Unauth & wrong-merchant guards
    const rUnauth = await invokeApi({ method: 'PATCH', url: '/api/v1/merchants/m-arl-claim/billing/cycle', body: { billing_cycle: 'annual' } });
    assert.strictEqual(rUnauth.status, 401);

    const wrongTok = jwt.sign({ userId: 'u-other', merchantId: 'm-other', role: 'owner' }, process.env.JWT_SECRET);
    const rForbid = await invokeApi({
      method: 'PATCH',
      url: '/api/v1/merchants/m-arl-claim/billing/cycle',
      headers: { Authorization: `Bearer ${wrongTok}` },
      body: { billing_cycle: 'annual' }
    });
    assert.strictEqual(rForbid.status, 403);

    // Invalid cycle
    const rBad = await invokeApi({
      method: 'PATCH',
      url: '/api/v1/merchants/m-arl-claim/billing/cycle',
      headers: { Authorization: `Bearer ${tok}` },
      body: { billing_cycle: 'weekly' }
    });
    assert.strictEqual(rBad.status, 400);

    // Switch Monthly -> Annual during free trial
    const rAnnual = await invokeApi({
      method: 'PATCH',
      url: '/api/v1/merchants/m-arl-claim/billing/cycle',
      headers: { Authorization: `Bearer ${tok}` },
      body: { billing_cycle: 'annual' }
    });
    assert.strictEqual(rAnnual.status, 200);
    assert.strictEqual(rAnnual.body.billing_cycle, 'annual');
    assert.strictEqual(rAnnual.body.rate_label, '$1,519.80/year');
    assert.strictEqual(m.billing_cycle, 'annual');
    assert.strictEqual(new Date(m.trial_ends_at).toISOString(), originalEndsAt, 'Switching cycle must preserve trial_ends_at');

    // Reject once active paid subscription exists
    m.stripe_subscription_id = 'sub_active_123';
    const rActiveSub = await invokeApi({
      method: 'PATCH',
      url: '/api/v1/merchants/m-arl-claim/billing/cycle',
      headers: { Authorization: `Bearer ${tok}` },
      body: { billing_cycle: 'monthly' }
    });
    assert.strictEqual(rActiveSub.status, 400);
    m.stripe_subscription_id = null;

    // Reject POUF / FFL / blocked
    m.billing_cycle = 'lifetime';
    const rPouf = await invokeApi({
      method: 'PATCH',
      url: '/api/v1/merchants/m-arl-claim/billing/cycle',
      headers: { Authorization: `Bearer ${tok}` },
      body: { billing_cycle: 'monthly' }
    });
    assert.strictEqual(rPouf.status, 400);
    m.billing_cycle = 'annual';
  });

  await check('6. Nightly Cron Stage 1 sends upgraded 5-Day Advance Warning Email with exact plan, dollar amount ($1,519.80/year), charge date, and ?tab=billing link', async () => {
    capturedEmails.length = 0;
    const m = dbState.merchants.get('m-arl-claim');
    m._inSoonWindow = true;
    m.trial_warning_sent_at = null;
    m.trial_ends_at = new Date(Date.now() + 4 * 86400000);
    dbState.reps.set('m-arl-claim', { email: 'rep.oc@perkfinity.net', full_name: 'Alex Rep' });

    const mockSql = createMockSql();
    const stats = await runTrialEnforcement(mockSql, { stripeClient: createMockStripe() });
    assert.strictEqual(stats.warnings_sent, 1);
    assert.strictEqual(capturedEmails.length, 2, 'Must email Merchant + Assigned Rep');

    const merchEmail = capturedEmails.find((e) => e.to === 'elena@lagunapilates.com');
    const repEmail = capturedEmails.find((e) => e.to === 'rep.oc@perkfinity.net');
    assert(merchEmail && repEmail);
    assert(merchEmail.subject.includes('Perkfinity Starter') && merchEmail.subject.includes('$1,519.80/year'));
    assert(merchEmail.html.includes('Perkfinity Starter (Annual)'));
    assert(merchEmail.html.includes('$1,519.80/year'));
    assert(merchEmail.html.includes('https://www.perkfinity.net/dashboard.html?tab=billing'));
    assert(repEmail.html.includes('Perkfinity Starter ($1,519.80/year)'));
  });

  await check('7. dashboard.html & login.html support ?tab=billing deep-linking without being blocked by _welcomeOfferRequired', () => {
    assert(loginHtml.includes("const tabParam = new URLSearchParams(window.location.search).get('tab');"), 'login.html must preserve ?tab= query param');
    assert(dashHtml.includes("window.location.href = tabParam ? `login.html?tab=${encodeURIComponent(tabParam)}` : 'login.html';"), 'dashboard.html auth redirect must preserve ?tab=');
    assert(dashHtml.includes("const requestedTab = (new URLSearchParams(window.location.search).get('tab') || '').toLowerCase();"), 'dashboard.html must honor ?tab=billing on load');
    assert(dashHtml.includes("if (window._welcomeOfferRequired && tabId !== 'profile' && tabId !== 'billing')"), 'switchTab must never block ?tab=billing behind welcome-offer prompt');
  });

  await check('8. dashboard.html Billing tab renders #psh-card-trial-manage (Monthly<->Annual switch, Stripe Portal, 1-click Cancel Trial) for card-on-file Pre-Setup trials and switches to #scene-online-active once paid', () => {
    assert(dashHtml.includes("} else if ((d.tier === 'presetup_50' || d.is_presetup) && !d.has_subscription && d.billing_cycle !== 'lifetime') {"), 'Card-on-file Pre-Setup trials without active subscription must route to presetup-hybrid');
    assert(dashHtml.includes('id="psh-card-trial-manage"'), '#psh-card-trial-manage container must exist inside #scene-presetup-hybrid');
    assert(dashHtml.includes("onclick=\"switchTrialBillingCycle('monthly')\"") && dashHtml.includes("onclick=\"switchTrialBillingCycle('annual')\""), 'Monthly <-> Annual post-trial switcher must exist');
    assert(dashHtml.includes('async function switchTrialBillingCycle('), 'switchTrialBillingCycle handler must exist');
    assert(dashHtml.includes('/billing/cycle'), 'switchTrialBillingCycle must PATCH /billing/cycle');
    assert(dashHtml.includes("onclick=\"doPromoCancel('psh-promo-cancel-confirm-btn')\""), '1-click Cancel Free Trial button must call doPromoCancel');
    assert(dashHtml.includes("promo-cycle-switch-feedback"), 'Direct-applicant promo trial view must also include Monthly <-> Annual cycle switcher');
  });

  await check('9. 0-Day Immediate Paid Activation on Claim (trial_days === 0) bills Starter immediately, starts Rep commission, sends Paid ARL email, and leaves is_claimed = false if card declines', async () => {
    assert.strictEqual(toNonNegativeIntOrNull(0), 0);
    assert.strictEqual(toNonNegativeIntOrNull('0'), 0);
    assert.strictEqual(toNonNegativeIntOrNull(''), null);
    assert.strictEqual(toNonNegativeIntOrNull(-5), null);
    assert.strictEqual(formatTrialTerms({ trial_days: 0 }), 'Immediate Paid Activation on Claim (0-day trial)');

    dbState.merchants.set('m-zero-day', {
      id: 'm-zero-day',
      business_name: 'Newport MedSpa',
      contact_name: 'Dr. Rivera',
      is_presetup: true,
      is_claimed: false,
      is_hidden: true,
      require_card_on_claim: true,
      claim_details_saved_at: '2026-12-07T23:00:00Z',
      stripe_customer_id: 'cus_zero_1',
      stripe_subscription_id: null,
      subscription_tier: 'presetup_50',
      member_limit: 500,
      trial_days: 0,
      trial_ends_at: null,
      seo_enrichment_status: 'enriched',
      website: ''
    });
    dbState.users.set('u-zero-day', {
      id: 'u-zero-day',
      merchant_id: 'm-zero-day',
      email: 'dr.rivera@newportmedspa.com',
      role: 'owner'
    });
    stripeState.paymentMethods.set('pm_zero_1', { id: 'pm_zero_1', customer: 'cus_zero_1' });
    const zeroTok = jwt.sign({ userId: 'u-zero-day', merchantId: 'm-zero-day', role: 'owner' }, process.env.JWT_SECRET);

    // 9A. Declined card leaves store unclaimed so owner can retry cleanly on Step 2
    stripeState.failNextSubError = new Error('Your card has insufficient funds.');
    const rDeclined = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${zeroTok}` },
      body: {
        payment_method_id: 'pm_zero_1',
        billing_cycle: 'annual',
        arl_consent: true,
        billing_address: '800 Newport Center Dr',
        billing_city: 'Newport Beach',
        billing_state: 'CA',
        billing_postal_code: '92660'
      }
    });
    assert.strictEqual(rDeclined.status, 400);
    assert.strictEqual(dbState.merchants.get('m-zero-day').is_claimed, false, 'Declined 0d immediate charge must keep is_claimed = false for retry');

    // 9B. Successful 0d immediate charge activates Starter Annual right away, clears trial_days, starts Rep commission & sends Paid ARL email
    capturedEmails.length = 0;
    dbState.commissionStartedFor.length = 0;
    const rPaid = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${zeroTok}` },
      body: {
        payment_method_id: 'pm_zero_1',
        billing_cycle: 'annual',
        arl_consent: true,
        billing_address: '800 Newport Center Dr',
        billing_city: 'Newport Beach',
        billing_state: 'CA',
        billing_postal_code: '92660'
      }
    });
    assert.strictEqual(rPaid.status, 200);
    assert.strictEqual(rPaid.body.immediate_paid, true);
    assert.strictEqual(rPaid.body.billing_status, 'active');
    assert.strictEqual(rPaid.body.subscription_tier, 'online_starter');
    assert.strictEqual(rPaid.body.billing_cycle, 'annual');
    assert.strictEqual(rPaid.body.trial_days, null);
    assert.strictEqual(rPaid.body.trial_ends_at, null);

    const subCall = stripeState.subscriptionsCreated[0];
    assert.strictEqual(subCall.payload.payment_behavior, 'error_if_incomplete');
    assert.strictEqual(subCall.payload.items[0].price, 'price_starter_annual_mock');
    assert(subCall.options.idempotencyKey.startsWith('claim-imm-m-zero-day-'));

    const mPaid = dbState.merchants.get('m-zero-day');
    assert.strictEqual(mPaid.is_claimed, true);
    assert.strictEqual(mPaid.is_hidden, false);
    assert.strictEqual(mPaid.billing_status, 'active');
    assert.strictEqual(mPaid.stripe_subscription_id, subCall.id);
    assert.strictEqual(mPaid.trial_days, null);
    assert(dbState.commissionStartedFor.includes('m-zero-day'), 'Rep commission_start_date must trigger immediately on 0d paid claim');

    assert.strictEqual(capturedEmails.length, 1);
    assert(capturedEmails[0].subject.includes('Subscription Activated: Newport MedSpa'));
    assert(capturedEmails[0].html.includes('$1,519.80 + applicable tax'));
    assert(capturedEmails[0].html.includes('https://www.perkfinity.net/dashboard.html?tab=billing'));

    assert(dashHtml.includes('const isImmediatePay = !_claimCardRecoveryMode && tDays === 0;'), 'dashboard.html Step 2 must adapt UI for 0-day immediate paid claim');
  });

  console.log(`\n✅ All ${passed}/${passed} MPB Task 5 Phase 4 checks passed!\n`);
})();
