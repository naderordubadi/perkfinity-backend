#!/usr/bin/env node
/**
 * End-to-End Integration Test against Neon DEV Database (`ep-bold-night`)
 *
 * SAFETY GUARD: Refuses to run unless DATABASE_URL points strictly to `ep-bold-night` (Dev DB).
 * 1. Applies 20261205_flexible_trials.sql idempotently on Dev DB.
 * 2. Verifies information_schema.columns & probe SELECTs.
 * 3. Boots local HTTP server wrapping backend/api/index.js and tests full Task 5 lifecycle
 *    (3 promo modes, Pre-Setup creation -> claim clock start, Days-only billing payload,
 *     Case-by-Case PATCH /trial-terms, QR existing-member grace vs new-shopper 403 block,
 *     Admin & Rep Red/Amber top-sorting, and runTrialEnforcement Stage 1 & Stage 2).
 * 4. Cleans up all temporary test rows in a `finally` block so Dev DB stays clean.
 */

const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../.env') });

const assert = require('assert');
const http = require('http');
const jwt = require('jsonwebtoken');
const { neon } = require('@neondatabase/serverless');

const dbUrl = process.env.DATABASE_URL || '';
if (!dbUrl.includes('ep-bold-night')) {
  console.error('❌ ABORT: DATABASE_URL does not point to Neon Dev DB (ep-bold-night)!');
  process.exit(1);
}

process.env.NODE_ENV = 'test'; // Prevents live Brevo emails & live IndexNow pings during Dev DB E2E
const ADMIN_SECRET = process.env.ADMIN_SECRET || 'dev_admin_secret_test';
process.env.ADMIN_SECRET = ADMIN_SECRET;
if (!process.env.JWT_SECRET) process.env.JWT_SECRET = 'dev_jwt_secret_test';

const sql = neon(dbUrl);
const handler = require('../api/index');
const { runTrialEnforcement } = require('../api/cron/enforce-trials');

function requestJson(baseUrl, method, urlPath, { headers = {}, body } = {}) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlPath, baseUrl);
    const payload = body !== undefined ? JSON.stringify(body) : null;
    const req = http.request(
      {
        hostname: u.hostname,
        port: u.port,
        path: u.pathname + u.search,
        method,
        headers: {
          ...(payload ? { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(payload) } : {}),
          ...headers
        }
      },
      (res) => {
        let raw = '';
        res.on('data', (c) => (raw += c));
        res.on('end', () => {
          let json = null;
          try { json = JSON.parse(raw); } catch (_) {}
          resolve({ status: res.statusCode, headers: res.headers, json, raw });
        });
      }
    );
    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
}

(async () => {
  console.log('\n🚀 Step 1: Applying 20261205_flexible_trials.sql to Neon DEV DB (ep-bold-night)...');

  await sql`ALTER TABLE "AdminAccessCode" ADD COLUMN IF NOT EXISTS "trial_days" INT DEFAULT NULL`;
  await sql`
    DO $$
    BEGIN
      ALTER TABLE "AdminAccessCode" ALTER COLUMN "member_limit" DROP NOT NULL;
    EXCEPTION WHEN OTHERS THEN
      NULL;
    END $$
  `;
  await sql`
    ALTER TABLE "Merchant"
      ADD COLUMN IF NOT EXISTS "trial_days" INT DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "trial_ends_at" TIMESTAMPTZ DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "trial_warning_sent_at" TIMESTAMPTZ DEFAULT NULL,
      ADD COLUMN IF NOT EXISTS "trial_paused_reason" TEXT DEFAULT NULL
  `;
  await sql`
    CREATE INDEX IF NOT EXISTS "idx_merchant_trial_ends_at"
      ON "Merchant" ("trial_ends_at")
      WHERE "trial_ends_at" IS NOT NULL
  `;

  console.log('🔎 Step 2: Running Pre-Flight information_schema.columns & Probe SELECTs...');
  const cols = await sql`
    SELECT table_name, column_name, data_type, is_nullable
    FROM information_schema.columns
    WHERE table_schema = 'public'
      AND (
        (table_name = 'AdminAccessCode' AND column_name IN ('member_limit', 'trial_days'))
        OR (table_name = 'Merchant' AND column_name IN ('billing_starts_at_member_count', 'trial_days', 'trial_ends_at', 'trial_warning_sent_at', 'trial_paused_reason'))
      )
    ORDER BY table_name, column_name
  `;
  console.table(cols);
  assert.strictEqual(cols.length, 7, 'Expected all 7 flexible trial columns in information_schema.columns');

  const acMemCol = cols.find(c => c.table_name === 'AdminAccessCode' && c.column_name === 'member_limit');
  assert.strictEqual(acMemCol.is_nullable, 'YES', 'AdminAccessCode.member_limit must be nullable for Days-Only codes');

  await sql`SELECT id, business_name, trial_days, trial_ends_at, trial_warning_sent_at, trial_paused_reason FROM "Merchant" LIMIT 1`;
  await sql`SELECT id, code, member_limit, trial_days FROM "AdminAccessCode" LIMIT 1`;
  console.log('  ✓ Pre-flight schema & probe SELECTs passed on Neon Dev DB!\n');

  // Boot local API server
  const server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (c) => (raw += c));
    req.on('end', () => {
      if (raw) {
        try { req.body = JSON.parse(raw); } catch (_) { req.body = {}; }
      } else {
        req.body = {};
      }
      handler(req, res);
    });
  });

  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  const adminToken = jwt.sign({ role: 'admin', email: 'admin@perkfinity.net' }, process.env.JWT_SECRET, { expiresIn: '1h' });
  const adminHeaders = { Authorization: `Bearer ${adminToken}` };

  const createdCodeIds = [];
  const createdMerchantIds = [];
  const createdUserIds = [];
  const tag = Date.now().toString(36).toUpperCase();

  try {
    console.log('🧪 Step 3: Running Live End-to-End API Tests against Neon Dev DB...');

    // 3A. 3 Promo Code Modes (Members-only, Days-only, Dual)
    const codeMem = `TESTMEM-${tag}`;
    const codeDays = `TESTDAYS-${tag}`;
    const codeDual = `TESTDUAL-${tag}`;

    for (const spec of [
      { custom_code: codeMem, member_limit: 40, trial_days: null },
      { custom_code: codeDays, member_limit: null, trial_days: 45 },
      { custom_code: codeDual, member_limit: 75, trial_days: 60 }
    ]) {
      const r = await requestJson(baseUrl, 'POST', '/api/v1/admin/access-codes', {
        headers: adminHeaders,
        body: { type: 'extended_trial', expires_in_days: 14, label: 'Dev E2E Test', ...spec }
      });
      assert.strictEqual(r.status, 201, `Create code ${spec.custom_code} failed: ${r.raw}`);
      const v = await requestJson(baseUrl, 'GET', `/api/v1/admin/access-codes/validate?code=${encodeURIComponent(spec.custom_code)}`);
      assert.strictEqual(v.status, 200);
      assert.strictEqual(v.json.data.member_limit, spec.member_limit);
      assert.strictEqual(v.json.data.trial_days, spec.trial_days);
    }
    const codeRows = await sql`SELECT id FROM "AdminAccessCode" WHERE code IN (${codeMem}, ${codeDays}, ${codeDual})`;
    codeRows.forEach(r => createdCodeIds.push(r.id));
    console.log('  ✓ 3A: All 3 Promo Code modes (Members-only, Days-only, Dual) created & validated on Dev DB');

    // 3B. Days-Only Pre-Setup + Dual Pre-Setup + Claim Clock Start
    const psDualRes = await requestJson(baseUrl, 'POST', '/api/v1/admin/merchants/presetup', {
      headers: adminHeaders,
      body: {
        business_name: `E2E Dual Cafe ${tag}`,
        business_category: 'Cafes, Bakery & Desserts',
        address: '100 Spectrum Center Dr',
        city: 'Irvine',
        state: 'CA',
        zip: '92618',
        welcome_offer_text: '20% Off First Coffee',
        member_limit: 2,
        trial_days: 30,
        is_hidden: true
      }
    });
    assert(psDualRes.status === 200 || psDualRes.status === 201, `Create Dual Pre-Setup failed: ${psDualRes.raw}`);
    const dualId = psDualRes.json.data.id || psDualRes.json.data.merchant?.id;
    createdMerchantIds.push(dualId);

    const [beforeClaim] = await sql`SELECT is_claimed, is_hidden, member_limit, trial_days, trial_ends_at FROM "Merchant" WHERE id = ${dualId}`;
    assert.strictEqual(beforeClaim.is_claimed, false);
    assert.strictEqual(beforeClaim.is_hidden, true);
    assert.strictEqual(beforeClaim.member_limit, 2);
    assert.strictEqual(beforeClaim.trial_days, 30);
    assert.strictEqual(beforeClaim.trial_ends_at, null, 'Unclaimed Pre-Setup trial_ends_at MUST stay NULL before claim');

    // Verify PATCH /trial-terms on unclaimed stealth Pre-Setup keeps is_hidden = true & trial_ends_at = NULL
    const patchStealth = await requestJson(baseUrl, 'PATCH', `/api/v1/admin/merchants/${dualId}/trial-terms`, {
      headers: adminHeaders,
      body: { member_limit: 2, trial_days: 45 }
    });
    assert.strictEqual(patchStealth.status, 200);
    const [afterStealthPatch] = await sql`SELECT is_hidden, trial_days, trial_ends_at FROM "Merchant" WHERE id = ${dualId}`;
    assert.strictEqual(afterStealthPatch.is_hidden, true, 'Stealth unclaimed Pre-Setup must NOT be unhidden by PATCH /trial-terms');
    assert.strictEqual(afterStealthPatch.trial_days, 45);
    assert.strictEqual(afterStealthPatch.trial_ends_at, null);

    // Claim Pre-Setup -> verify trial_ends_at clock starts strictly on claim!
    const [ownerRow] = await sql`SELECT id, email FROM "MerchantUser" WHERE merchant_id = ${dualId} LIMIT 1`;
    const tempJwt = jwt.sign({ userId: ownerRow.id, merchantId: dualId, role: 'owner' }, process.env.JWT_SECRET, { expiresIn: '1h' });
    const claimRes = await requestJson(baseUrl, 'POST', '/api/v1/merchants/claim', {
      headers: { Authorization: `Bearer ${tempJwt}` },
      body: {
        contact_name: 'E2E Owner',
        phone: '9495550199',
        email: `e2e.claimed.${tag.toLowerCase()}@example.com`,
        password: 'TestPassword123!'
      }
    });
    assert.strictEqual(claimRes.status, 200, `Claim failed: ${claimRes.raw}`);
    const claimedJwt = claimRes.json.token;

    const [afterClaim] = await sql`SELECT is_claimed, is_hidden, trial_ends_at FROM "Merchant" WHERE id = ${dualId}`;
    assert.strictEqual(afterClaim.is_claimed, true);
    assert.strictEqual(afterClaim.is_hidden, false);
    assert(afterClaim.trial_ends_at !== null, 'Claiming Pre-Setup MUST start trial_ends_at clock');
    console.log('  ✓ 3B: Pre-Setup stealth safety + Claim clock start verified on Dev DB');

    // 3C. Days-Only Pre-Setup -> verify GET /billing preserves member_limit = null & is_presetup = true
    const psDaysOnlyRes = await requestJson(baseUrl, 'POST', '/api/v1/admin/merchants/presetup', {
      headers: adminHeaders,
      body: {
        business_name: `E2E DaysOnly Salon ${tag}`,
        business_category: 'Hair & Barber Shops',
        address: '200 Crown Valley Pkwy',
        city: 'Mission Viejo',
        state: 'CA',
        zip: '92691',
        welcome_offer_text: '$15 Off Haircut',
        member_limit: null,
        trial_days: 60,
        is_hidden: true
      }
    });
    assert(psDaysOnlyRes.status === 200 || psDaysOnlyRes.status === 201, `Create Days-Only Pre-Setup failed: ${psDaysOnlyRes.raw}`);
    const daysOnlyId = psDaysOnlyRes.json.data.id || psDaysOnlyRes.json.data.merchant?.id;
    createdMerchantIds.push(daysOnlyId);
    const [doOwner] = await sql`SELECT id FROM "MerchantUser" WHERE merchant_id = ${daysOnlyId} LIMIT 1`;
    const doJwt = jwt.sign({ userId: doOwner.id, merchantId: daysOnlyId, role: 'owner' }, process.env.JWT_SECRET, { expiresIn: '1h' });
    const billingRes = await requestJson(baseUrl, 'GET', `/api/v1/merchants/${daysOnlyId}/billing`, {
      headers: { Authorization: `Bearer ${doJwt}` }
    });
    assert.strictEqual(billingRes.status, 200);
    assert.strictEqual(billingRes.json.data.member_limit, null, 'Days-Only Pre-Setup member_limit must stay null (not 100)');
    assert.strictEqual(billingRes.json.data.is_presetup, true, 'GET /billing must return is_presetup = true');
    assert.strictEqual(billingRes.json.data.trial_days, 60);
    console.log('  ✓ 3C: Days-Only Pre-Setup billing payload verified (member_limit = null, is_presetup = true)');

    // 3D. Real-Time Member Cap Trigger + Existing-Member QR Grace vs New-Shopper 403 Block
    const [qrRow] = await sql`SELECT public_code FROM "QrCode" WHERE merchant_id = ${dualId} LIMIT 1`;
    const u1 = `u1-${tag.toLowerCase()}`, u2 = `u2-${tag.toLowerCase()}`, u3 = `u3-${tag.toLowerCase()}`;
    for (const [uid, em] of [[u1, `u1.${tag}@example.com`], [u2, `u2.${tag}@example.com`], [u3, `u3.${tag}@example.com`]]) {
      await sql`INSERT INTO "User" (id, email, full_name, created_at) VALUES (${uid}, ${em}, 'E2E Shopper', NOW())`;
      createdUserIds.push(uid);
    }
    const jwtU1 = jwt.sign({ userId: u1 }, process.env.JWT_SECRET, { expiresIn: '1h' });
    const jwtU2 = jwt.sign({ userId: u2 }, process.env.JWT_SECRET, { expiresIn: '1h' });
    const jwtU3 = jwt.sign({ userId: u3 }, process.env.JWT_SECRET, { expiresIn: '1h' });

    // Member 1 joins (1/2)
    const scan1 = await requestJson(baseUrl, 'GET', `/api/v1/qr/resolve/${qrRow.public_code}`, { headers: { Authorization: `Bearer ${jwtU1}` } });
    assert.strictEqual(scan1.status, 200);
    // Member 2 joins (2/2 -> hits 100% cap -> auto-hides & sets trial_paused_reason = 'member_cap'!)
    const scan2 = await requestJson(baseUrl, 'GET', `/api/v1/qr/resolve/${qrRow.public_code}`, { headers: { Authorization: `Bearer ${jwtU2}` } });
    assert.strictEqual(scan2.status, 200);

    const [atCapMerch] = await sql`SELECT is_hidden, trial_paused_reason FROM "Merchant" WHERE id = ${dualId}`;
    assert.strictEqual(atCapMerch.is_hidden, true, '100% Pre-Setup cap must set is_hidden = true');
    assert.strictEqual(atCapMerch.trial_paused_reason, 'member_cap', '100% Pre-Setup cap must set trial_paused_reason = member_cap');

    // New shopper 3 scanning QR MUST get 403
    const scanNewBlocked = await requestJson(baseUrl, 'GET', `/api/v1/qr/resolve/${qrRow.public_code}`, { headers: { Authorization: `Bearer ${jwtU3}` } });
    assert.strictEqual(scanNewBlocked.status, 403, 'New shopper must be blocked at cap with 403');

    // Existing member 1 scanning QR MUST still get 200 to redeem saved perk!
    const scanExistingAllowed = await requestJson(baseUrl, 'GET', `/api/v1/qr/resolve/${qrRow.public_code}`, { headers: { Authorization: `Bearer ${jwtU1}` } });
    assert.strictEqual(scanExistingAllowed.status, 200, 'Existing member MUST still resolve QR & view saved offer when paused');
    console.log('  ✓ 3D: 100% cap SEO auto-hide + New Shopper 403 block + Existing Member 200 grace verified');

    // 3E. Case-by-Case Trial Extension restores visibility while preserving trial_ends_at when only member_limit changes
    const prevEndsIso = new Date(afterClaim.trial_ends_at).toISOString();
    const extendRes = await requestJson(baseUrl, 'PATCH', `/api/v1/admin/merchants/${dualId}/trial-terms`, {
      headers: adminHeaders,
      body: { member_limit: 10, trial_days: 45 }
    });
    assert.strictEqual(extendRes.status, 200);
    assert.strictEqual(extendRes.json.data.unpaused, true, 'Extending member_limit past current count must unpause & restore visibility');
    const [afterExtend] = await sql`SELECT is_hidden, trial_paused_reason, trial_ends_at FROM "Merchant" WHERE id = ${dualId}`;
    assert.strictEqual(afterExtend.is_hidden, false);
    assert.strictEqual(afterExtend.trial_paused_reason, null);
    assert.strictEqual(new Date(afterExtend.trial_ends_at).toISOString(), prevEndsIso, 'Changing only member_limit must preserve existing trial_ends_at');
    console.log('  ✓ 3E: Case-by-Case Trial Editor unpause & trial_ends_at preservation verified');

    // 3F. Nightly Cron Stage 1 (5d warning) & Stage 2 (expiration) against real Dev DB rows
    await sql`UPDATE "Merchant" SET trial_ends_at = NOW() + INTERVAL '3 days', trial_warning_sent_at = NULL WHERE id = ${dualId}`;
    const cronStage1 = await runTrialEnforcement(sql, { stripeClient: null });
    assert(cronStage1.warnings_sent >= 1, 'Cron Stage 1 must flag merchant within 5 days');
    const [warnedRow] = await sql`SELECT trial_warning_sent_at FROM "Merchant" WHERE id = ${dualId}`;
    assert(warnedRow.trial_warning_sent_at !== null, 'trial_warning_sent_at must be stamped');

    await sql`UPDATE "Merchant" SET trial_ends_at = NOW() - INTERVAL '1 hour', trial_paused_reason = NULL WHERE id = ${dualId}`;
    const cronStage2 = await runTrialEnforcement(sql, { stripeClient: null });
    assert(cronStage2.paused_no_card >= 1, 'Cron Stage 2 must pause expired Pre-Setup merchant');
    const [expRow] = await sql`SELECT is_hidden, trial_paused_reason, account_blocked FROM "Merchant" WHERE id = ${dualId}`;
    assert.strictEqual(expRow.is_hidden, true);
    assert.strictEqual(expRow.trial_paused_reason, 'trial_days_expired');
    assert.strictEqual(expRow.account_blocked, false, 'Pre-Setup pause keeps account_blocked = false so existing members can redeem');
    console.log('  ✓ 3F: Nightly Cron Stage 1 (Amber 5d) & Stage 2 (Expired SEO pause) verified on Dev DB');

    // 3G. Admin Merchants API returns Red Alert computed state
    const adminList = await requestJson(baseUrl, 'GET', '/api/v1/admin/merchants', { headers: adminHeaders });
    assert.strictEqual(adminList.status, 200);
    const foundDual = adminList.json.data.merchants.find(m => m.id === dualId);
    assert(foundDual && foundDual.trial_alert && foundDual.trial_alert.priority === 0, 'Expired merchant carries Red priority=0 alert');
    console.log('  ✓ 3G: Admin list Red priority=0 alert state verified');

    // 3H. Pre-Setup [No Limit] + [No Limit] (Free Forever) & Active Paid Account Trial Lock (400 Not Applicable)
    const psFreeForeverRes = await requestJson(baseUrl, 'POST', '/api/v1/admin/merchants/presetup', {
      headers: adminHeaders,
      body: {
        business_name: `E2E FreeForever Boutique ${tag}`,
        business_category: 'Retail & Boutiques',
        address: '300 Center Ave',
        city: 'Irvine',
        state: 'CA',
        zip: '92618',
        welcome_offer_text: '15% Off Purchase',
        member_limit: null,
        trial_days: null,
        is_hidden: true
      }
    });
    assert(psFreeForeverRes.status === 200 || psFreeForeverRes.status === 201, `Free Forever Pre-Setup failed: ${psFreeForeverRes.raw}`);
    const ffId = psFreeForeverRes.json.data.id || psFreeForeverRes.json.data.merchant?.id;
    createdMerchantIds.push(ffId);
    const [ffRow] = await sql`SELECT member_limit, trial_days FROM "Merchant" WHERE id = ${ffId}`;
    assert.strictEqual(ffRow.member_limit, null);
    assert.strictEqual(ffRow.trial_days, null);

    // Simulate active paid subscriber and confirm PATCH /trial-terms rejects with 400 Not Applicable
    await sql`UPDATE "Merchant" SET subscription_tier = 'online_starter', billing_status = 'active', stripe_subscription_id = 'sub_live_test_lock', member_limit = 500 WHERE id = ${ffId}`;
    const paidLockRes = await requestJson(baseUrl, 'PATCH', `/api/v1/admin/merchants/${ffId}/trial-terms`, {
      headers: adminHeaders,
      body: { member_limit: 50, trial_days: 60 }
    });
    assert.strictEqual(paidLockRes.status, 400, 'Active paid merchant MUST reject trial-terms override with 400');
    const [still500] = await sql`SELECT member_limit, trial_days FROM "Merchant" WHERE id = ${ffId}`;
    assert.strictEqual(still500.member_limit, 500, 'Paid merchant member_limit must stay untouched at 500');
    assert.strictEqual(still500.trial_days, null);
    console.log('  ✓ 3H: Pre-Setup [No Limit]+[No Limit] Free Forever & Paid Account Not-Applicable Lock verified\n');

    console.log('✅ ALL NEON DEV DB MIGRATION & LIVE END-TO-END CHECKS PASSED!\n');
  } finally {
    server.close();
    // Clean up all temporary E2E test records from Dev DB
    for (const mid of createdMerchantIds) {
      await sql`DELETE FROM "Redemption" WHERE campaign_id IN (SELECT id FROM "Campaign" WHERE merchant_id = ${mid})`.catch(() => {});
      await sql`DELETE FROM "MerchantMember" WHERE merchant_id = ${mid}`.catch(() => {});
      await sql`DELETE FROM "Campaign" WHERE merchant_id = ${mid}`.catch(() => {});
      await sql`DELETE FROM "QrCode" WHERE merchant_id = ${mid}`.catch(() => {});
      await sql`DELETE FROM "MerchantLocation" WHERE merchant_id = ${mid}`.catch(() => {});
      await sql`DELETE FROM "MerchantUser" WHERE merchant_id = ${mid}`.catch(() => {});
      await sql`DELETE FROM "Merchant" WHERE id = ${mid}`.catch(() => {});
    }
    for (const uid of createdUserIds) {
      await sql`DELETE FROM "User" WHERE id = ${uid}`.catch(() => {});
    }
    for (const cid of createdCodeIds) {
      await sql`DELETE FROM "AdminAccessCode" WHERE id = ${cid}`.catch(() => {});
    }
    console.log('🧹 Cleaned up temporary Dev DB E2E test rows.');
  }
})();
