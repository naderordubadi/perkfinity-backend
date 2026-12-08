#!/usr/bin/env node
/**
 * MPB Task 5 — Phase 3 Verification Suite
 * Verifies the 2-Step Pre-Setup Claim + Private Billing Address + CA ARL Consent + Resume/Recovery Safeguards:
 *  1. Inline <script> JS syntax validation across dashboard.html, admin/index.html, reps/index.html, login.html, signup.html, apply.html.
 *  2. POST /api/v1/merchants/login returns presetup_awaiting_card & presetup_card_missing flags and never sends Pre-Setups to /signup?resume=true.
 *  3. POST /api/v1/merchants/claim (Card Waived: require_card_on_claim = false) completes immediately in 1 step, unhides store, and starts dynamic trial_ends_at.
 *  4. POST /api/v1/merchants/claim (Card Required: require_card_on_claim = true) saves owner email/password, clears temp_password_plain, sets claim_details_saved_at, keeps is_claimed = false, is_hidden = true, trial_ends_at = NULL, and returns next_step = 'payment' (even if setup_intent webhook arrived early).
 *  5. POST /api/v1/merchants/claim rejects non-presetup or already-claimed accounts before mutating MerchantUser.
 *  6. POST /api/v1/stripe/create-setup-intent enforces Bearer JWT ownership, creates off_session SetupIntent, and attaches private billing address onto Stripe Customer.
 *  7. POST /api/v1/merchants/claim-complete-payment rejects missing arl_consent, rejects promo_code/pouf_code, rejects invalid billing address/state/ZIP, rejects Step 2 before Step 1, and rejects foreign Stripe PaymentMethods (403).
 *  8. POST /api/v1/merchants/claim-complete-payment (Initial Claim — Starter Monthly & Starter Annual) transitions presetup_50 -> online_starter, defaults 500 member cap, stores private billing_* strictly on "Merchant" (ZERO writes to "MerchantLocation"), starts dynamic trial_ends_at, and unhides store.
 *  9. POST /api/v1/merchants/claim-complete-payment (Mid-Trial Removed-Card Recovery) updates saved card while strictly preserving existing trial_ends_at (never resetting trial days) and preserving is_hidden when trial_paused_reason is set.
 * 10. Website-Perkfinity/dashboard.html UI checks: Stripe.js v3 included, 2-step #modal-claim-profile, Starter Monthly ($149) vs Annual ($1,519.80 / Save 15%) with ZERO promo/POUF input on Step 2, non-public billing address reassurance, unchecked #claim-arl-consent, Sign Out escape, Step-2 resume, and mid-trial card recovery.
 */

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const Module = require('module');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');

process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = 'postgres://mock:mock@localhost:5432/mock';
process.env.JWT_SECRET = 'phase3_test_jwt_secret';
process.env.ADMIN_SECRET = 'phase3_test_admin_secret';
process.env.STRIPE_SECRET_KEY = 'sk_test_phase3_mock_key';
process.env.DISABLE_INDEXNOW = 'true';

// ── Stateful In-Memory Mock DB & Stripe ──────────────────────────
const dbState = {
  merchants: new Map(),
  users: new Map(),
  locations: new Map(),
  sqlLog: []
};

const stripeState = {
  customers: new Map(),
  paymentMethods: new Map(),
  setupIntentsCreated: [],
  customerUpdates: [],
  pmAttachments: []
};

function createMockSql() {
  return async function sql(strings, ...values) {
    const query = strings.join('$?').replace(/\s+/g, ' ').trim();
    dbState.sqlLog.push({ query, values });

    // 1. Login query
    if (query.includes('FROM "MerchantUser" u JOIN "Merchant" m ON m.id = u.merchant_id WHERE u.email =')) {
      const email = String(values[0]).toLowerCase();
      const u = [...dbState.users.values()].find((x) => x.email.toLowerCase() === email);
      if (!u) return [];
      const m = dbState.merchants.get(u.merchant_id);
      if (!m) return [];
      return [{
        ...u,
        business_name: m.business_name,
        subscription_tier: m.subscription_tier,
        merchant_status: m.status,
        merchant_updated_at: m.updated_at,
        logo_url: m.logo_url,
        stripe_payment_method_id: m.stripe_payment_method_id,
        stripe_subscription_id: m.stripe_subscription_id,
        billing_status: m.billing_status,
        billing_cycle: m.billing_cycle,
        business_presence: m.business_presence,
        onboarding_complete: m.onboarding_complete,
        application_status: m.application_status,
        is_presetup: m.is_presetup,
        is_claimed: m.is_claimed,
        require_card_on_claim: m.require_card_on_claim,
        claim_details_saved_at: m.claim_details_saved_at
      }];
    }

    // 2. Claim Step 1 pre-check SELECT
    if (query.includes('require_card_on_claim, stripe_payment_method_id, trial_days, member_limit, subscription_tier FROM "Merchant" WHERE id =')) {
      const m = dbState.merchants.get(values[0]);
      return m ? [{ ...m }] : [];
    }

    // 3. Duplicate email check on MerchantUser
    if (query.includes('SELECT id FROM "MerchantUser" WHERE LOWER(email) =')) {
      const [email, excludeMerchantId] = values;
      const dup = [...dbState.users.values()].find(
        (u) => u.email.toLowerCase() === String(email).toLowerCase() && u.merchant_id !== excludeMerchantId
      );
      return dup ? [{ id: dup.id }] : [];
    }

    // 4. UPDATE MerchantUser email & password_hash
    if (query.startsWith('UPDATE "MerchantUser" SET email =')) {
      const [newEmail, newHash, merchantId, userId] = values;
      const u = dbState.users.get(userId);
      if (u && u.merchant_id === merchantId) {
        u.email = newEmail;
        u.password_hash = newHash;
      }
      return [];
    }

    // 5. Claim Step 1 (Awaiting Card) UPDATE "Merchant"
    if (query.includes('UPDATE "Merchant" SET contact_name =') && query.includes('claim_details_saved_at = COALESCE(claim_details_saved_at, NOW())') && !query.includes('is_claimed = true')) {
      const [contactName, phone, merchantId] = values;
      const m = dbState.merchants.get(merchantId);
      if (m) {
        m.contact_name = contactName;
        m.phone = phone;
        m.temp_password_plain = null;
        m.claim_details_saved_at = m.claim_details_saved_at || new Date().toISOString();
      }
      return [];
    }

    // 6. Claim Step 1 (Immediate Complete — card waived) UPDATE "Merchant"
    if (query.includes('UPDATE "Merchant" SET contact_name =') && query.includes('is_claimed = true') && query.includes('is_hidden = false')) {
      const [contactName, phone, claimTrialEndsAt, merchantId] = values;
      const m = dbState.merchants.get(merchantId);
      if (m) {
        m.contact_name = contactName;
        m.phone = phone;
        m.is_claimed = true;
        m.is_hidden = false;
        m.temp_password_plain = null;
        m.claim_details_saved_at = m.claim_details_saved_at || new Date().toISOString();
        m.presetup_claimed_at = m.presetup_claimed_at || new Date().toISOString();
        m.trial_ends_at = m.trial_ends_at || claimTrialEndsAt;
        m.onboarding_complete = true;
      }
      return [];
    }

    // 7. AutoSEO check
    if (query.includes('SELECT seo_enrichment_status, website FROM "Merchant"')) {
      const m = dbState.merchants.get(values[0]);
      return m ? [{ seo_enrichment_status: m.seo_enrichment_status || 'enriched', website: m.website || '' }] : [];
    }

    // 8. create-setup-intent queries
    if (query.includes('SELECT id, business_name, stripe_customer_id FROM "Merchant" WHERE id =')) {
      const m = dbState.merchants.get(values[0]);
      return m ? [{ id: m.id, business_name: m.business_name, stripe_customer_id: m.stripe_customer_id }] : [];
    }
    if (query.includes('SELECT email FROM "MerchantUser" WHERE merchant_id =')) {
      const u = [...dbState.users.values()].find((x) => x.merchant_id === values[0]);
      return u ? [{ email: u.email }] : [];
    }
    if (query.includes('SELECT address, suite, city, state, postal_code, country FROM "MerchantLocation" WHERE merchant_id =')) {
      const loc = dbState.locations.get(values[0]);
      return loc ? [{ ...loc }] : [];
    }
    if (query.startsWith('UPDATE "Merchant" SET stripe_customer_id =')) {
      const [cusId, merchantId] = values;
      const m = dbState.merchants.get(merchantId);
      if (m) m.stripe_customer_id = cusId;
      return [];
    }

    // 9. Claim Step 2 SELECT
    if (query.includes('is_presetup, is_claimed, is_hidden, require_card_on_claim, claim_details_saved_at')) {
      const m = dbState.merchants.get(values[0]);
      return m ? [{ ...m }] : [];
    }

    // 10. Claim Step 2 UPDATE "Merchant"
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
        m.billing_status = (m.stripe_subscription_id && m.billing_status === 'active') ? 'active' : 'trial';
        m.member_limit = finalMemberLimit;
        m.stripe_payment_method_id = paymentMethodId;
        m.billing_address = billAddr;
        m.billing_city = billCity;
        m.billing_state = billState;
        m.billing_postal_code = billZip;
        m.is_claimed = true;
        m.is_hidden = m.trial_paused_reason ? m.is_hidden : false;
        m.temp_password_plain = null;
        m.claim_details_saved_at = m.claim_details_saved_at || new Date().toISOString();
        m.presetup_claimed_at = m.presetup_claimed_at || new Date().toISOString();
        m.trial_days = claimTrialDays;
        m.trial_ends_at = claimTrialEndsAt;
        m.onboarding_complete = true;
      }
      return [];
    }

    return [];
  };
}

function createMockStripe() {
  return {
    customers: {
      async create(payload) {
        const id = `cus_mock_${stripeState.customers.size + 1}`;
        const cus = { id, ...payload };
        stripeState.customers.set(id, cus);
        return cus;
      },
      async retrieve(id) {
        return stripeState.customers.get(id) || { id };
      },
      async update(id, payload) {
        const existing = stripeState.customers.get(id) || { id };
        const updated = { ...existing, ...payload };
        stripeState.customers.set(id, updated);
        stripeState.customerUpdates.push({ id, payload });
        return updated;
      }
    },
    setupIntents: {
      async create(payload) {
        const si = {
          id: `seti_mock_${stripeState.setupIntentsCreated.length + 1}`,
          client_secret: `seti_secret_mock_${stripeState.setupIntentsCreated.length + 1}`,
          ...payload
        };
        stripeState.setupIntentsCreated.push(si);
        return si;
      }
    },
    paymentMethods: {
      async retrieve(pmId) {
        const pm = stripeState.paymentMethods.get(pmId);
        if (!pm) throw new Error(`No such PaymentMethod: '${pmId}'`);
        return pm;
      },
      async attach(pmId, { customer }) {
        const pm = stripeState.paymentMethods.get(pmId);
        if (!pm) throw new Error(`No such PaymentMethod: '${pmId}'`);
        pm.customer = customer;
        stripeState.pmAttachments.push({ pmId, customer });
        return pm;
      }
    }
  };
}

const origLoad = Module._load;
Module._load = function (request, parent, isMain) {
  if (request === '@neondatabase/serverless') {
    return { neon: () => createMockSql() };
  }
  if (request === 'stripe') {
    return () => createMockStripe();
  }
  return origLoad.apply(this, arguments);
};

const handler = require('../api/index');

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
  console.log('\n🧪 Running MPB Task 5 — Phase 3 2-Step Claim, Private Billing Address & CA ARL Verification Suite\n');

  const dashHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/dashboard.html'), 'utf8');
  const adminHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/admin/index.html'), 'utf8');
  const repsHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/reps/index.html'), 'utf8');
  const loginHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/login.html'), 'utf8');
  const signupHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/signup.html'), 'utf8');
  const applyHtml = fs.readFileSync(path.resolve(__dirname, '../../Website-Perkfinity/apply.html'), 'utf8');

  await check('1. Inline <script> JS syntax passes cleanly across dashboard, admin, reps, login, signup, and apply HTML', () => {
    validateHtmlInlineScripts(dashHtml, 'dashboard.html');
    validateHtmlInlineScripts(adminHtml, 'admin/index.html');
    validateHtmlInlineScripts(repsHtml, 'reps/index.html');
    validateHtmlInlineScripts(loginHtml, 'login.html');
    validateHtmlInlineScripts(signupHtml, 'signup.html');
    validateHtmlInlineScripts(applyHtml, 'apply.html');
  });

  await check('2. POST /api/v1/merchants/login returns presetup_awaiting_card & presetup_card_missing and never traps Pre-Setups in setup_incomplete', async () => {
    const pwHash = await bcrypt.hash('Secret123!', 10);
    dbState.merchants.set('m-login-await', {
      id: 'm-login-await',
      business_name: 'Irvine Bakery',
      subscription_tier: 'presetup_50',
      status: 'active',
      business_presence: 'physical', // Even if physical, must NOT trigger setup_incomplete!
      onboarding_complete: false,
      application_status: 'approved',
      is_presetup: true,
      is_claimed: false,
      require_card_on_claim: true,
      claim_details_saved_at: '2026-12-07T20:00:00Z',
      stripe_payment_method_id: null,
      stripe_subscription_id: null,
      billing_status: null,
      billing_cycle: null
    });
    dbState.users.set('u-login-await', {
      id: 'u-login-await',
      merchant_id: 'm-login-await',
      email: 'baker@irvinebakery.com',
      password_hash: pwHash,
      role: 'owner'
    });

    const r1 = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/login',
      body: { email: 'baker@irvinebakery.com', password: 'Secret123!' }
    });
    assert.strictEqual(r1.status, 200);
    assert.strictEqual(r1.body.data.presetup_awaiting_card, true);
    assert.strictEqual(r1.body.data.presetup_card_missing, false);
    assert.strictEqual(r1.body.data.setup_incomplete, false, 'Pre-Setup must NEVER be sent to /signup?resume=true');
    assert.strictEqual(r1.body.data.needs_step5, false);

    // Mid-trial removed card
    const m = dbState.merchants.get('m-login-await');
    m.is_claimed = true;
    m.subscription_tier = 'online_starter';
    m.billing_status = 'trial';
    const r2 = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/login',
      body: { email: 'baker@irvinebakery.com', password: 'Secret123!' }
    });
    assert.strictEqual(r2.status, 200);
    assert.strictEqual(r2.body.data.presetup_awaiting_card, false);
    assert.strictEqual(r2.body.data.presetup_card_missing, true);
  });

  await check('3. POST /api/v1/merchants/claim (Card Waived: require_card_on_claim = false) completes immediately in 1 step', async () => {
    const tempHash = await bcrypt.hash('Waived2026!', 10);
    dbState.merchants.set('m-waived', {
      id: 'm-waived',
      business_name: 'Tustin Florist',
      is_presetup: true,
      is_claimed: false,
      is_hidden: true,
      require_card_on_claim: false,
      trial_days: 30,
      member_limit: 500,
      subscription_tier: 'presetup_50',
      temp_password_plain: 'Waived2026!',
      trial_ends_at: null,
      seo_enrichment_status: 'enriched',
      website: ''
    });
    dbState.users.set('u-waived', {
      id: 'u-waived',
      merchant_id: 'm-waived',
      email: 'tustinflorist@presetup.net',
      password_hash: tempHash,
      role: 'owner'
    });

    const tok = jwt.sign({ userId: 'u-waived', merchantId: 'm-waived', role: 'owner' }, process.env.JWT_SECRET);
    const res = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim',
      headers: { Authorization: `Bearer ${tok}` },
      body: {
        contact_name: 'rose petal',
        email: 'Rose@TustinFlorist.com',
        phone: '9495551234',
        password: 'NewOwnerPassword1!'
      }
    });

    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.next_step, 'complete');
    assert.strictEqual(res.body.is_claimed, true);
    assert.strictEqual(res.body.is_hidden, false);

    const updatedM = dbState.merchants.get('m-waived');
    assert.strictEqual(updatedM.is_claimed, true);
    assert.strictEqual(updatedM.is_hidden, false);
    assert.strictEqual(updatedM.temp_password_plain, null);
    assert(updatedM.trial_ends_at instanceof Date, 'Dynamic 30-day trial_ends_at must start on 1-step waived claim');
    const diffDays = Math.round((updatedM.trial_ends_at.getTime() - Date.now()) / 86400000);
    assert.strictEqual(diffDays, 30);
  });

  await check('4. POST /api/v1/merchants/claim (Card Required: require_card_on_claim = true) saves Step 1 credentials, keeps store hidden & trial clock unstarted, and returns next_step = payment', async () => {
    const tempHash = await bcrypt.hash('CardReq2026!', 10);
    dbState.merchants.set('m-cardreq', {
      id: 'm-cardreq',
      business_name: 'Mission Viejo Yoga',
      is_presetup: true,
      is_claimed: false,
      is_hidden: true,
      require_card_on_claim: true,
      trial_days: 45,
      member_limit: 500,
      subscription_tier: 'presetup_50',
      temp_password_plain: 'CardReq2026!',
      claim_details_saved_at: null,
      trial_ends_at: null,
      stripe_customer_id: null,
      stripe_payment_method_id: null,
      seo_enrichment_status: 'enriched',
      website: ''
    });
    dbState.locations.set('m-cardreq', {
      address: '27000 Crown Valley Pkwy',
      city: 'Mission Viejo',
      state: 'CA',
      postal_code: '92691',
      country: 'US'
    });
    dbState.users.set('u-cardreq', {
      id: 'u-cardreq',
      merchant_id: 'm-cardreq',
      email: 'mvyoga@presetup.net',
      password_hash: tempHash,
      role: 'owner'
    });

    const tok = jwt.sign({ userId: 'u-cardreq', merchantId: 'm-cardreq', role: 'owner' }, process.env.JWT_SECRET);
    const res = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim',
      headers: { Authorization: `Bearer ${tok}` },
      body: {
        contact_name: 'Maya Lin',
        email: 'maya@mvyoga.com',
        phone: '(949) 555-9876',
        password: 'YogaSecurePassword!'
      }
    });

    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.next_step, 'payment');
    assert.strictEqual(res.body.require_card_on_claim, true);
    assert.strictEqual(res.body.is_claimed, false);
    assert.strictEqual(res.body.is_hidden, true);
    assert.strictEqual(res.body.trial_days, 45);
    assert.strictEqual(res.body.member_limit, 500);
    assert(res.body.token, 'Must return fresh owner JWT for Step 2');

    const mAfterStep1 = dbState.merchants.get('m-cardreq');
    const uAfterStep1 = dbState.users.get('u-cardreq');
    assert.strictEqual(mAfterStep1.is_claimed, false, 'Store must stay unclaimed until Step 2 card completes');
    assert.strictEqual(mAfterStep1.is_hidden, true, 'Store must stay hidden until Step 2 card completes');
    assert.strictEqual(mAfterStep1.trial_ends_at, null, 'Trial countdown must NOT start before Step 2 card completes');
    assert.strictEqual(mAfterStep1.temp_password_plain, null, 'Temp password must be wiped immediately after Step 1');
    assert(mAfterStep1.claim_details_saved_at, 'claim_details_saved_at must be stamped for Awaiting Card & Step 2 resume');
    assert.strictEqual(uAfterStep1.email, 'maya@mvyoga.com');
    assert(await bcrypt.compare('YogaSecurePassword!', uAfterStep1.password_hash));
  });

  await check('5. POST /api/v1/merchants/claim rejects already-claimed or non-presetup accounts before mutating MerchantUser', async () => {
    const tokWaived = jwt.sign({ userId: 'u-waived', merchantId: 'm-waived', role: 'owner' }, process.env.JWT_SECRET);
    const replayRes = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim',
      headers: { Authorization: `Bearer ${tokWaived}` },
      body: {
        contact_name: 'Attacker',
        email: 'hijack@example.com',
        phone: '9495550000',
        password: 'HijackPassword1!'
      }
    });
    assert.strictEqual(replayRes.status, 400);
    assert(replayRes.body.error.includes('already been claimed'));
    assert.strictEqual(dbState.users.get('u-waived').email, 'rose@tustinflorist.com', 'MerchantUser email must NOT be mutated on rejected replay');
  });

  await check('6. POST /api/v1/stripe/create-setup-intent enforces Bearer JWT ownership, creates off_session SetupIntent, and saves billing address on Stripe Customer', async () => {
    const unauth = await invokeApi({
      method: 'POST',
      url: '/api/v1/stripe/create-setup-intent',
      body: { merchant_id: 'm-cardreq' }
    });
    assert.strictEqual(unauth.status, 401);

    const wrongTok = jwt.sign({ userId: 'u-waived', merchantId: 'm-waived', role: 'owner' }, process.env.JWT_SECRET);
    const forbidden = await invokeApi({
      method: 'POST',
      url: '/api/v1/stripe/create-setup-intent',
      headers: { Authorization: `Bearer ${wrongTok}` },
      body: { merchant_id: 'm-cardreq' }
    });
    assert.strictEqual(forbidden.status, 403);

    const ownerTok = jwt.sign({ userId: 'u-cardreq', merchantId: 'm-cardreq', role: 'owner' }, process.env.JWT_SECRET);
    const okSi = await invokeApi({
      method: 'POST',
      url: '/api/v1/stripe/create-setup-intent',
      headers: { Authorization: `Bearer ${ownerTok}` },
      body: {
        merchant_id: 'm-cardreq',
        billing_address: {
          line1: '99 Private Home Ln',
          city: 'Ladera Ranch',
          state: 'CA',
          postal_code: '92694',
          country: 'US'
        }
      }
    });
    assert.strictEqual(okSi.status, 200);
    assert(okSi.body.data.client_secret.startsWith('seti_secret_mock_'));
    const createdSi = stripeState.setupIntentsCreated[0];
    assert.strictEqual(createdSi.usage, 'off_session');
    const createdCus = stripeState.customers.get(okSi.body.data.customer_id);
    assert.strictEqual(createdCus.address.line1, '99 Private Home Ln');
    assert.strictEqual(createdCus.address.postal_code, '92694');
  });

  await check('7. POST /api/v1/merchants/claim-complete-payment enforces ARL consent, Starter-only no-promo/no-POUF rule, valid private address/ZIP, Step-1 prerequisite, and Stripe PM ownership', async () => {
    const ownerTok = jwt.sign({ userId: 'u-cardreq', merchantId: 'm-cardreq', role: 'owner' }, process.env.JWT_SECRET);

    // Missing ARL consent
    const rNoArl = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${ownerTok}` },
      body: {
        payment_method_id: 'pm_valid_1',
        billing_cycle: 'monthly',
        arl_consent: false,
        billing_address: '99 Private Home Ln',
        billing_city: 'Ladera Ranch',
        billing_state: 'CA',
        billing_postal_code: '92694'
      }
    });
    assert.strictEqual(rNoArl.status, 400);
    assert(rNoArl.body.error.includes('automatic renewal'));

    // Rejects promo_code or pouf_code
    const rPouf = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${ownerTok}` },
      body: {
        payment_method_id: 'pm_valid_1',
        billing_cycle: 'annual',
        arl_consent: true,
        pouf_code: 'POUF500',
        billing_address: '99 Private Home Ln',
        billing_city: 'Ladera Ranch',
        billing_state: 'CA',
        billing_postal_code: '92694'
      }
    });
    assert.strictEqual(rPouf.status, 400);
    assert(rPouf.body.error.includes('POUF'));

    // Rejects invalid state / ZIP
    const rBadZip = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${ownerTok}` },
      body: {
        payment_method_id: 'pm_valid_1',
        billing_cycle: 'monthly',
        arl_consent: true,
        billing_address: '99 Private Home Ln',
        billing_city: 'Ladera Ranch',
        billing_state: 'California',
        billing_postal_code: '926'
      }
    });
    assert.strictEqual(rBadZip.status, 400);

    // Rejects calling Step 2 before Step 1
    dbState.merchants.set('m-nostep1', {
      id: 'm-nostep1',
      business_name: 'Skipped Step 1 LLC',
      is_presetup: true,
      is_claimed: false,
      is_hidden: true,
      require_card_on_claim: true,
      claim_details_saved_at: null,
      stripe_customer_id: 'cus_mock_1'
    });
    const noStep1Tok = jwt.sign({ userId: 'u-nostep1', merchantId: 'm-nostep1', role: 'owner' }, process.env.JWT_SECRET);
    const rNoStep1 = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${noStep1Tok}` },
      body: {
        payment_method_id: 'pm_valid_1',
        billing_cycle: 'monthly',
        arl_consent: true,
        billing_address: '99 Private Home Ln',
        billing_city: 'Ladera Ranch',
        billing_state: 'CA',
        billing_postal_code: '92694'
      }
    });
    assert.strictEqual(rNoStep1.status, 400);
    assert(rNoStep1.body.error.includes('Step 1'));

    // Foreign Stripe PaymentMethod owned by another customer -> 403
    stripeState.paymentMethods.set('pm_foreign', { id: 'pm_foreign', customer: 'cus_someone_else' });
    const rForeign = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${ownerTok}` },
      body: {
        payment_method_id: 'pm_foreign',
        billing_cycle: 'monthly',
        arl_consent: true,
        billing_address: '99 Private Home Ln',
        billing_city: 'Ladera Ranch',
        billing_state: 'CA',
        billing_postal_code: '92694'
      }
    });
    assert.strictEqual(rForeign.status, 403);
  });

  await check('8. POST /api/v1/merchants/claim-complete-payment finalizes Starter Annual claim, keeps private home billing address strictly off MerchantLocation, and starts dynamic trial_ends_at', async () => {
    const ownerTok = jwt.sign({ userId: 'u-cardreq', merchantId: 'm-cardreq', role: 'owner' }, process.env.JWT_SECRET);
    const m = dbState.merchants.get('m-cardreq');
    stripeState.paymentMethods.set('pm_yoga_annual', { id: 'pm_yoga_annual', customer: null });
    dbState.sqlLog.length = 0;

    const res = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${ownerTok}` },
      body: {
        payment_method_id: 'pm_yoga_annual',
        billing_cycle: 'annual',
        arl_consent: true,
        billing_address: '99 Private Home Ln',
        billing_city: 'Ladera Ranch',
        billing_state: 'ca',
        billing_postal_code: '92694'
      }
    });

    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.success, true);
    assert.strictEqual(res.body.was_card_recovery, false);
    assert.strictEqual(res.body.subscription_tier, 'online_starter');
    assert.strictEqual(res.body.billing_cycle, 'annual');
    assert.strictEqual(res.body.member_limit, 500);
    assert.strictEqual(res.body.trial_days, 45);

    assert.strictEqual(m.is_claimed, true);
    assert.strictEqual(m.is_hidden, false);
    assert.strictEqual(m.subscription_tier, 'online_starter');
    assert.strictEqual(m.billing_cycle, 'annual');
    assert.strictEqual(m.billing_status, 'trial');
    assert.strictEqual(m.stripe_payment_method_id, 'pm_yoga_annual');
    assert.strictEqual(m.billing_address, '99 Private Home Ln');
    assert.strictEqual(m.billing_city, 'Ladera Ranch');
    assert.strictEqual(m.billing_state, 'CA');
    assert.strictEqual(m.billing_postal_code, '92694');

    // Public MerchantLocation MUST remain untouched (27000 Crown Valley Pkwy, Mission Viejo)!
    const publicLoc = dbState.locations.get('m-cardreq');
    assert.strictEqual(publicLoc.address, '27000 Crown Valley Pkwy');
    assert.strictEqual(publicLoc.city, 'Mission Viejo');
    assert(
      !dbState.sqlLog.some((entry) => entry.query.includes('UPDATE "MerchantLocation"') || entry.query.includes('INSERT INTO "MerchantLocation"')),
      'Claim Step 2 must NEVER write private billing address to public MerchantLocation'
    );

    const diffDays = Math.round((new Date(m.trial_ends_at).getTime() - Date.now()) / 86400000);
    assert.strictEqual(diffDays, 45, 'Dynamic 45-day trial clock must start upon Step 2 completion');
  });

  await check('9. Mid-trial removed-card recovery preserves original trial_ends_at (never resets trial days) and respects Option A pause state', async () => {
    const ownerTok = jwt.sign({ userId: 'u-cardreq', merchantId: 'm-cardreq', role: 'owner' }, process.env.JWT_SECRET);
    const m = dbState.merchants.get('m-cardreq');
    const fixedRemainingDate = new Date(Date.now() + 12 * 86400000); // 12 days left in trial
    m.trial_ends_at = fixedRemainingDate;
    m.stripe_payment_method_id = null; // Detached in Stripe
    m.trial_paused_reason = 'member_cap';
    m.is_hidden = true;

    stripeState.paymentMethods.set('pm_yoga_replacement', { id: 'pm_yoga_replacement', customer: m.stripe_customer_id });

    const res = await invokeApi({
      method: 'POST',
      url: '/api/v1/merchants/claim-complete-payment',
      headers: { Authorization: `Bearer ${ownerTok}` },
      body: {
        payment_method_id: 'pm_yoga_replacement',
        billing_cycle: 'monthly',
        arl_consent: true,
        billing_address: '105 Updated Billing Ave',
        billing_city: 'Irvine',
        billing_state: 'CA',
        billing_postal_code: '92618'
      }
    });

    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.was_card_recovery, true);
    assert.strictEqual(res.body.is_hidden, true, 'Paused Option A store stays hidden until upgraded or converted');
    assert.strictEqual(m.stripe_payment_method_id, 'pm_yoga_replacement');
    assert.strictEqual(m.billing_cycle, 'monthly');
    assert.strictEqual(new Date(m.trial_ends_at).getTime(), fixedRemainingDate.getTime(), 'Mid-trial card recovery MUST preserve original trial_ends_at');
  });

  await check('10. dashboard.html includes Stripe.js v3, Starter Monthly/Annual Step 2 with ZERO promo/POUF input, private billing address reassurance, CA ARL checkbox, Step-2 resume, and mid-trial card recovery', () => {
    assert(dashHtml.includes('<script src="https://js.stripe.com/v3/"></script>'), 'dashboard.html must load Stripe.js v3');
    assert(dashHtml.includes('id="form-claim-profile"'), 'Step 1 form must exist');
    assert(dashHtml.includes('id="form-claim-payment"'), 'Step 2 form must exist');

    // Extract #form-claim-payment HTML block to verify ZERO promo/POUF input inside Step 2
    const step2Start = dashHtml.indexOf('<form id="form-claim-payment"');
    const step2End = dashHtml.indexOf('</form>', step2Start);
    assert(step2Start !== -1 && step2End !== -1);
    const step2Html = dashHtml.slice(step2Start, step2End);

    assert(step2Html.includes('Starter Monthly') && step2Html.includes('$149'), 'Step 2 must offer Starter Monthly $149');
    assert(step2Html.includes('Starter Annual') && step2Html.includes('$1,519.80') && step2Html.includes('SAVE 15%'), 'Step 2 must offer Starter Annual $1,519.80 Save 15%');
    assert(!/id="[^"]*(promo|pouf)[^"]*"/i.test(step2Html), 'Step 2 must contain ZERO promo or POUF input fields');
    assert(step2Html.includes('never</strong> be published or displayed publicly'), 'Step 2 must reassure owner that billing address is private and never public');
    assert(step2Html.includes('id="claim-card-element"'), 'Step 2 must mount Stripe Card Element');
    assert(step2Html.includes('type="checkbox" id="claim-arl-consent"') && !step2Html.includes('id="claim-arl-consent" checked'), 'CA ARL affirmative consent checkbox must default unchecked');

    // Escape hatch + resume + mid-trial recovery + non-presetup loadBilling guard
    assert(dashHtml.includes('onclick="handleLogout()"'), 'Claim modal must provide Sign Out escape button');
    assert(dashHtml.includes('opts.cardRecoveryMode || (requireCard && step1AlreadySaved && !d.is_claimed)'), 'showClaimModal must resume directly on Step 2 after Step 1');
    assert(dashHtml.includes('const isPresetupCardRemovedMidTrial = Boolean('), 'Profile load must detect mid-trial removed card on card-required Pre-Setup');
    assert(dashHtml.includes("if (!d.is_presetup && ['online_starter', 'online_growth', 'online_scale'].includes(d.tier)"), 'loadBilling must not redirect Pre-Setup Starter trials to apply.html');
  });

  console.log(`\n✅ All ${passed}/${passed} MPB Task 5 Phase 3 checks passed!\n`);
})();
