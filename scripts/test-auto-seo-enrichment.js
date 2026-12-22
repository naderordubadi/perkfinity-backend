#!/usr/bin/env node
/**
 * Unit + Live Neon Dev DB End-to-End Verification Suite
 * Ongoing Task 8: Automated Website-to-SEO Enrichment Engine (Option 1)
 *
 * SAFETY GUARD: Refuses to run unless DATABASE_URL points strictly to `ep-bold-night` (Neon Dev DB).
 */

const path = require('path');
const fs = require('fs');
const vm = require('vm');
const assert = require('assert');
const http = require('http');
const jwt = require('jsonwebtoken');

require('dotenv').config({ path: path.resolve(__dirname, '../.env') });

const dbUrl = process.env.DATABASE_URL || '';
if (!dbUrl.includes('ep-bold-night')) {
  console.error('❌ ABORT: DATABASE_URL does not point to Neon Dev DB (ep-bold-night)!');
  process.exit(1);
}

process.env.DISABLE_INDEXNOW = 'true';
if (!process.env.JWT_SECRET) process.env.JWT_SECRET = 'dev_jwt_secret_test';

const { neon } = require('@neondatabase/serverless');
const sql = neon(dbUrl);

const {
  normalizeMerchantWebsite,
  validateEnrichmentResult,
  enrichMerchantSeo
} = require('../api/_seo-enrichment');
const handler = require('../api/index');
const { buildMerchantIndexNowUrls } = require('../api/lib/_merchant-slug');
const { classifyMerchantSEO } = require('../../Website-Perkfinity/api/_seo-keywords');
const { buildStorePageHtml } = require('../../Website-Perkfinity/api/store-page');
const { buildDealsPageHtml, buildDirectoryPageHtml, buildCodesPageHtml } = require('../../Website-Perkfinity/api/deals-page');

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
  console.log('\n🧪 Running Automated Website-to-SEO Enrichment Verification Suite...\n');

  // ── UNIT 1: URL Normalization & Social/Localhost Guards ──────────────────
  assert.strictEqual(normalizeMerchantWebsite('bonsaimedandwellness.com'), 'https://bonsaimedandwellness.com');
  assert.strictEqual(normalizeMerchantWebsite('http://www.dermfx.com/'), 'https://www.dermfx.com');
  assert.strictEqual(normalizeMerchantWebsite('https://instagram.com/mybiz'), null);
  assert.strictEqual(normalizeMerchantWebsite('https://www.yelp.com/biz/test'), null);
  assert.strictEqual(normalizeMerchantWebsite('http://localhost:3000/test'), null);
  assert.strictEqual(normalizeMerchantWebsite('http://127.0.0.1/test'), null);
  assert.strictEqual(normalizeMerchantWebsite('https://www.perkfinity.net/store/abc'), null);
  assert.strictEqual(normalizeMerchantWebsite('mailto:test@example.com'), null);
  console.log('  ✓ UNIT 1: URL normalization & social/SSRF guards passed');

  // ── UNIT 2: Quality Gate & Anti-Block Validation ─────────────────────────
  assert.strictEqual(
    validateEnrichmentResult({ confidence: 'low', niche_headline: 'Med Spa', seo_summary: 'Valid summary length more than thirty-five chars.', services: ['Botox', 'Fillers'] }).ok,
    false
  );
  assert.strictEqual(
    validateEnrichmentResult({ confidence: 'high', niche_headline: 'Access Denied 403 Forbidden', seo_summary: 'Cloudflare waiting room blocked access to the website.', services: ['Botox', 'Fillers'] }).ok,
    false
  );
  assert.strictEqual(
    validateEnrichmentResult({ confidence: 'high', niche_headline: 'Med Spa', seo_summary: 'Valid summary length more than thirty-five chars.', services: ['OnlyOne'] }).ok,
    false
  );
  const validRes = validateEnrichmentResult({
    confidence: 'high',
    niche_headline: 'Botox, Fillers & IV Hydration in Mission Viejo',
    seo_summary: 'Medical spa offering Botox, dermal fillers, IV therapy, and peptide treatments in Mission Viejo.',
    services: ['Botox & Dysport', 'Dermal Fillers', 'botox & dysport', 'IV Hydration', 'Peptide Therapy']
  }, { city: 'Mission Viejo' });
  assert.strictEqual(validRes.ok, true);
  assert.strictEqual(validRes.niche_headline, 'Botox, Fillers & IV Hydration');
  assert.strictEqual(validRes.services.length, 4); // case-insensitive dedup
  console.log('  ✓ UNIT 2: Quality gate & city-leak stripping passed');

  // ── UNIT 3: _seo-keywords.js Enrichment vs Un-Enriched Fallback (Option A 4-Layer) ──
  const enrichedSeo = classifyMerchantSEO({
    business_name: 'Test Aesthetic Spa',
    city: 'Mission Viejo',
    state: 'CA',
    postal_code: '92691',
    welcome_offer_text: '$50 Off First Visit',
    promo_description: 'Generic fallback description.',
    business_category: 'Beauty, Spa & Wellness',
    seo_niche_headline: 'Botox, Microneedling & IV Hydration',
    seo_summary: 'Personalized aesthetics specializing in Botox, RF microneedling, and IV hydration.',
    seo_keywords: ['Botox & Dysport', 'RF microneedling', 'IV hydration therapy']
  });
  assert(enrichedSeo.pageTitle.length <= 68, `Expected <=68 chars, got ${enrichedSeo.pageTitle.length}`);
  assert(enrichedSeo.pageTitle.startsWith('Botox'), `Expected Service-First title, got: ${enrichedSeo.pageTitle}`);
  assert(enrichedSeo.h1Subtitle.includes('Botox, Microneedling & IV Hydration'));
  assert(enrichedSeo.metaDescription.includes('Personalized aesthetics specializing in Botox, RF microneedling'));
  assert.strictEqual(enrichedSeo.dynamicTerms[0], 'Botox & Dysport');
  assert(Array.isArray(enrichedSeo.cleanEntityTopics) && enrichedSeo.cleanEntityTopics.includes('Botox & Dysport'));
  assert(!enrichedSeo.cleanEntityTopics.some(t => /\bvouchers?\b/i.test(t)), 'cleanEntityTopics must not include synthetic vouchers noise');

  const hvacSeo = classifyMerchantSEO({
    business_name: 'Coastline Comfort Systems',
    city: 'Mission Viejo',
    state: 'CA',
    postal_code: '92692',
    welcome_offer_text: 'Free Estimate at Your Location!',
    promo_description: 'Residential and commercial HVAC services.',
    business_category: 'Home, Auto & Trade',
    seo_niche_headline: 'Heating and Air Conditioning, HVAC Repair, Installation & Maintenance',
    seo_keywords: ['heating and air conditioning', 'HVAC contractor', 'HVAC repair', 'AC repair & maintenance']
  });
  assert.strictEqual(hvacSeo.schemaType, 'HVACBusiness');
  assert(hvacSeo.pageTitle.length <= 68, `Expected HVAC <=68 chars, got ${hvacSeo.pageTitle.length}`);
  assert(hvacSeo.pageTitle.includes('HVAC') && hvacSeo.pageTitle.includes('Mission Viejo'));

  const fallbackSeo = classifyMerchantSEO({
    business_name: 'Plain Hair Studio',
    city: 'Irvine',
    state: 'CA',
    postal_code: '92618',
    welcome_offer_text: '20% Off Haircut',
    promo_description: 'Local hair studio in Irvine.',
    business_category: 'Hair & Barber Shops'
  });
  assert.strictEqual(fallbackSeo.nicheId, 'hair_barber');
  assert(fallbackSeo.pageTitle.length <= 68);
  assert(fallbackSeo.pageTitle.includes('Hair Salon Deals in Irvine'));
  assert(fallbackSeo.h1Subtitle.includes('Hair Salon & Barbershop'));
  console.log('  ✓ UNIT 3: _seo-keywords.js Option A 4-layer enrichment & fallback passed');

  // ── UNIT 4: Portal Search JS Syntax Checks ───────────────────────────────
  for (const file of ['Website-Perkfinity/localperks-view.html', 'Website-Perkfinity/codes-view.html']) {
    const html = fs.readFileSync(path.resolve(__dirname, '../../', file), 'utf8');
    [...html.matchAll(/<script([^>]*)>([\s\S]*?)<\/script>/gi)].forEach(m => {
      if (!m[1].includes('ld+json') && m[2].trim()) new vm.Script(m[2]);
    });
    assert(html.includes('seo_keywords'), `${file} must search seo_keywords`);
  }
  console.log('  ✓ UNIT 4: localperks-view.html & codes-view.html JS syntax & SEO search checks passed');

  // ── UNIT 5: PERMANENT SEO ENGINE LOCK SUITE (Prevents Any Future Modifier / Copy Regression) ──
  {
    const azStore = {
      id: 'lock-az',
      slug: 'a-z-tech-automotive',
      business_name: 'A-Z Tech Automotive',
      business_presence: 'hybrid',
      business_category: 'Home, Auto & Trade',
      address: 'Visit Us 23672 Via Fabricante',
      city: 'Mission Viejo',
      state: 'CA',
      postal_code: '92691',
      website: 'https://www.a-ztechautomotive.com/?utm_source=test',
      welcome_offer_text: 'New Customer Special; $25 Off Any Service of $100 or More',
      seo_niche_headline: 'Collision Repair, Engine Work & Auto Maintenance',
      seo_summary: 'Full-service auto repair in Mission Viejo, CA specializing in collision repair, engine and transmission work, brakes, and routine maintenance since 1988.',
      seo_keywords: ['Cafes', 'Bakery & Desserts', 'collision repair', 'auto body repair', 'auto paint repair', 'frame repair', 'engine repair', 'brake repair & maintenance']
    };
    const azSeo = classifyMerchantSEO(azStore);
    const azHtml = buildStorePageHtml(azStore, []);
    const azAbout = (azHtml.match(/class="store-seo-overview-text">([\s\S]*?)<\/p>/) || [])[1] || '';
    const azFaqs = [...azHtml.matchAll(/class="store-faq-(?:q|a)">(?:<span>)?([\s\S]*?)(?:<\/span>)?<\/(?:summary|p)>/g)].map(x => x[1]).join(' ');
    const azVisible = `${azAbout} ${azFaqs}`;

    assert(azSeo.pageTitle.length <= 68 && azSeo.pageTitle.includes('Deals in Mission Viejo, CA'), `Title lock failed: ${azSeo.pageTitle}`);
    assert(!/\bDeals\b/i.test(azSeo.h1Subtitle), `Visible H1 subtitle must stay classy without "Deals": ${azSeo.h1Subtitle}`);
    assert(!/& CA\b/.test(azSeo.metaDescription), `State comma corruption in meta: ${azSeo.metaDescription}`);
    assert(/\bauto repair\b/i.test(azVisible) && /\bcollision\b/i.test(azVisible), 'Both broad "auto repair" and specific "collision" must appear in visible copy');
    for (const mod of ['deals', 'offers', 'specials', 'coupons', 'discounts', 'promo codes', 'promotion']) {
      assert(new RegExp(mod, 'i').test(azVisible), `Local/Hybrid store visible copy missing locked search term "${mod}"`);
    }
    assert(!/Bakery|Cafes|Visit Us|utm_source/i.test(azVisible), `Dropdown category or noisy URL/address leaked into visible copy: ${azVisible}`);

    const socialOnlyStore = {
      id: 'lock-social',
      slug: 'jtp-consulting',
      business_name: 'JTP Consulting as it is',
      business_presence: 'hybrid',
      business_category: 'Professional & Financial',
      address: 'P.O Box 6155',
      city: 'Mission Viejo',
      state: 'CA',
      postal_code: '92692',
      website: 'https://www.linkedin.com/in/example?utm_source=share_via&utm_medium=member_android',
      welcome_offer_text: 'Free Consultation / First Visit',
      seo_niche_headline: 'Strategic Marketing & PR Advisory',
      seo_summary: 'Expert advisory practice in Mission Viejo offering strategic marketing, PR, and communications guidance.',
      seo_keywords: ['Professional & Financial', 'strategic marketing', 'public relations']
    };
    const socialHtml = buildStorePageHtml(socialOnlyStore, []);
    const socialVisible = (socialHtml.match(/<section class="store-seo-details"[\s\S]*?<\/section>/) || [])[0] || '';
    assert(!/linkedin\.com|utm_source|P\.O Box|at Mission Viejo, CA/i.test(socialVisible), `Social/PO-Box prose guard failed: ${socialVisible}`);

    const onlineBrand = {
      id: 'lock-online',
      slug: 'inya-new-york',
      business_name: 'INYA NEW YORK',
      business_presence: 'online',
      business_category: 'Retail & Boutiques',
      website: 'https://www.inyanewyork.com',
      welcome_offer_text: '30% Off Your Handbag Purchase',
      seo_niche_headline: 'Luxury Handbags and Shoulder Bags',
      seo_summary: 'Online nationwide store offering luxury shoulder bags and handbags for women.',
      seo_keywords: ['Retail & Boutiques', 'handbags', 'shoulder bags', 'luxury bags']
    };
    const onlineHtml = buildStorePageHtml(onlineBrand, []);
    const onlineVisible = (onlineHtml.match(/<section class="store-seo-details"[\s\S]*?<\/section>/) || [])[0] || '';
    for (const mod of ['promo codes', 'discount code', 'coupon codes', 'deals', 'special offers', 'discounts']) {
      assert(new RegExp(mod, 'i').test(onlineVisible), `Online brand visible copy missing locked search term "${mod}"`);
    }

    const cityHtml = buildDealsPageHtml('mission-viejo-ca', [azStore, socialOnlyStore]);
    const cityTitle = (cityHtml.match(/<title>([\s\S]*?)<\/title>/) || [])[1] || '';
    const cityMeta = (cityHtml.match(/<meta name="description" content="([^"]*)"/) || [])[1] || '';
    const cityH1 = (cityHtml.match(/<h1[^>]*>([\s\S]*?)<\/h1>/) || [])[1] || '';
    assert(cityTitle.replace(/&amp;/g, '&').length <= 68, `City title > 68c: ${cityTitle}`);
    assert(cityMeta.replace(/&amp;/g, '&').length <= 265, `City meta > 265c: ${cityMeta}`);
    assert(cityHtml.includes('href="https://www.perkfinity.net/deals/mission-viejo-ca"'), 'City canonical must use /deals/mission-viejo-ca');
    assert(azHtml.includes('href="/deals/mission-viejo-ca"'), 'Store breadcrumb must link to /deals/mission-viejo-ca');
    assert(!azHtml.includes('href="/deals/mission-viejo"'), 'Store breadcrumb must never link to state-less /deals/mission-viejo');

    const indexNowUrls = buildMerchantIndexNowUrls({
      slug: 'a-z-tech-automotive',
      businessName: 'A-Z Tech Automotive',
      businessPresence: 'hybrid',
      city: 'Mission Viejo',
      state: 'CA'
    });
    assert(indexNowUrls.includes('https://www.perkfinity.net/deals/mission-viejo-ca'), 'IndexNow must emit /deals/mission-viejo-ca');
    assert(!indexNowUrls.includes('https://www.perkfinity.net/deals/mission-viejo'), 'IndexNow must never emit state-less /deals/mission-viejo');

    for (const mod of ['Deals', 'Offers', 'Coupons', 'Specials']) {
      assert(cityTitle.includes(mod), `City <title> missing locked modifier "${mod}": ${cityTitle}`);
    }
    assert(/Deals/i.test(cityH1) && /Offers/i.test(cityH1), `City <h1> must include both Deals and Offers: ${cityH1}`);
    assert(/Deals &amp; Offers in Mission Viejo, CA/.test(cityHtml), 'City directory <h3> headings must include "Deals & Offers"');

    // Lock against "$1" / "$&" / "$'" regex backreference corruption in SSR script & JSON-LD hydration!
    for (const rendered of [cityHtml, buildDirectoryPageHtml([azStore]), buildCodesPageHtml([azStore, onlineBrand])]) {
      [...rendered.matchAll(/<script([^>]*)>([\s\S]*?)<\/script>/gi)].forEach(s => {
        if (s[1].includes('src=')) return;
        if (s[1].includes('ld+json')) JSON.parse(s[2]);
        else new vm.Script(s[2]);
      });
    }
  }
  console.log('  ✓ UNIT 5: Permanent SEO Engine Lock Suite (modifiers, broad-head, category/URL/address guards) passed');

  // ── LIVE DEV DB E2E SCENARIOS ────────────────────────────────────────────
  const createdMerchantIds = [];
  const server = http.createServer(async (req, res) => {
    if (req.method === 'POST' || req.method === 'PUT' || req.method === 'PATCH') {
      const chunks = [];
      for await (const ch of req) chunks.push(ch);
      const raw = Buffer.concat(chunks).toString('utf8');
      try { req.body = raw ? JSON.parse(raw) : {}; } catch { req.body = {}; }
    }
    return handler(req, res);
  });

  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  const baseUrl = `http://127.0.0.1:${port}`;
  const adminToken = jwt.sign({ role: 'admin', email: 'test-admin@perkfinity.net' }, process.env.JWT_SECRET, { expiresIn: '1h' });
  const adminHeaders = { Authorization: `Bearer ${adminToken}` };

  try {
    // E2E-1: Hidden Pre-Setup with real website -> live Gemini enrichment + stays hidden + preserves manual description check
    const r1 = await requestJson(baseUrl, 'POST', '/api/v1/admin/merchants/presetup', {
      headers: adminHeaders,
      body: {
        business_name: 'Dev E2E Bonsai SEO Test',
        business_category: 'Beauty, Spa & Wellness',
        welcome_offer_text: 'Free Consultation',
        address: '27725 Santa Margarita Pkwy',
        city: 'Mission Viejo',
        state: 'CA',
        zip: '92691',
        website: 'https://www.bonsaimedandwellness.com',
        is_hidden: true
      }
    });
    assert.strictEqual(r1.status, 200, 'Pre-Setup create failed: ' + r1.raw);
    const id1 = r1.json.data.id;
    createdMerchantIds.push(id1);

    const [row1] = await sql`
      SELECT id, is_hidden, promo_description, seo_niche_headline, seo_summary, seo_keywords, seo_enrichment_status, seo_source_url
      FROM "Merchant" WHERE id = ${id1}
    `;
    assert.strictEqual(row1.is_hidden, true, 'Must stay hidden during Pre-Setup');
    assert.strictEqual(row1.seo_enrichment_status, 'enriched', 'Real site must enrich cleanly with Gemini 3.5 Flash-Lite');
    assert(row1.seo_niche_headline && row1.seo_niche_headline.length >= 6);
    assert(row1.seo_summary && row1.seo_summary.length >= 35);
    assert(Array.isArray(row1.seo_keywords) && row1.seo_keywords.length >= 3);
    assert(row1.promo_description && row1.promo_description.length >= 35, 'Empty promo_description should auto-populate');
    console.log(`  ✓ E2E-1: Hidden Pre-Setup auto-enriched live via Gemini -> "${row1.seo_niche_headline}" | tags: [${row1.seo_keywords.slice(0, 4).join(', ')}]`);

    // E2E-2: Unreachable / Blocked website -> cleanly falls back without crashing
    const r2 = await requestJson(baseUrl, 'POST', '/api/v1/admin/merchants/presetup', {
      headers: adminHeaders,
      body: {
        business_name: 'Dev E2E Blocked Site Test',
        business_category: 'Auto Repair',
        welcome_offer_text: '$20 Off Oil Change',
        address: '100 Main St',
        city: 'Irvine',
        state: 'CA',
        zip: '92618',
        website: 'https://nonexistent-perkfinity-e2e-domain.invalid',
        promo_description: 'Manual shop bio should stay intact.',
        is_hidden: true
      }
    });
    assert.strictEqual(r2.status, 200);
    const id2 = r2.json.data.id;
    createdMerchantIds.push(id2);
    const [row2] = await sql`SELECT promo_description, seo_enrichment_status FROM "Merchant" WHERE id = ${id2}`;
    assert.strictEqual(row2.seo_enrichment_status, 'fallback');
    assert.strictEqual(row2.promo_description, 'Manual shop bio should stay intact.');
    console.log('  ✓ E2E-2: Unreachable/blocked site cleanly recorded "fallback" & preserved manual bio');

    // E2E-3: Toggle-visibility (is_hidden: false) triggers enrichment on 'pending' store before IndexNow
    await sql`UPDATE "Merchant" SET seo_enrichment_status = 'pending', seo_niche_headline = NULL, seo_summary = NULL, seo_keywords = NULL WHERE id = ${id1}`;
    const r3 = await requestJson(baseUrl, 'PATCH', `/api/v1/admin/merchants/${id1}/toggle-visibility`, {
      headers: adminHeaders,
      body: { is_hidden: false }
    });
    assert.strictEqual(r3.status, 200);
    const [row3] = await sql`SELECT is_hidden, seo_enrichment_status, seo_niche_headline FROM "Merchant" WHERE id = ${id1}`;
    assert.strictEqual(row3.is_hidden, false);
    assert.strictEqual(row3.seo_enrichment_status, 'enriched');
    assert(row3.seo_niche_headline && row3.seo_niche_headline.length >= 6);
    console.log('  ✓ E2E-3: Unhide on pending store automatically enriched before going live');

    // E2E-4: Public API + SSR store-page.js HTML includes real extracted SEO headline & keywords
    const rPub = await requestJson(baseUrl, 'GET', `/api/v1/public/local-merchants?id=${encodeURIComponent(id1)}`);
    assert.strictEqual(rPub.status, 200);
    assert.strictEqual(rPub.json.data.length, 1);
    const pubMerchant = rPub.json.data[0];
    assert(pubMerchant.slug && pubMerchant.slug.startsWith('dev-e2e-bonsai-seo-test'), 'Public API must expose permanent slug');
    assert(Array.isArray(pubMerchant.seo_keywords) && pubMerchant.seo_keywords.length >= 3);

    const storeHtml = buildStorePageHtml(pubMerchant, [pubMerchant]);
    const visHtmlDecoded = storeHtml
      .replace(/<script[\s\S]*?<\/script>/gi, '')
      .replace(/<head[\s\S]*?<\/head>/gi, '')
      .replace(/&amp;/g, '&');
    const decodedTitle = (storeHtml.match(/<title>([^<]+)<\/title>/)?.[1] || '').replace(/&amp;/g, '&');
    assert(decodedTitle.length > 10 && decodedTitle.length <= 68, `Expected concise <=68 char <title>, got ${decodedTitle.length}`);
    assert(!/<meta\s+name="keywords"/i.test(storeHtml), 'Store page must not emit <meta name="keywords">');
    assert(!storeHtml.includes('Services &amp; Specialties'), 'Store page must not render visible 10-chip keyword cloud');
    assert(visHtmlDecoded.includes(pubMerchant.seo_niche_headline), 'Visible <h1>/DOM must include enriched niche headline');
    assert(visHtmlDecoded.toLowerCase().includes(pubMerchant.seo_keywords[0].toLowerCase()), 'Visible HTML must include extracted primary service');

    // Verify backend city-counts and city+state local-merchants?city_slug=mission-viejo-ca
    const rCounts = await requestJson(baseUrl, 'GET', '/api/v1/public/city-counts');
    assert.strictEqual(rCounts.status, 200);
    assert(Array.isArray(rCounts.json.data) && rCounts.json.data.some(c => c.slug === 'mission-viejo-ca' && c.state === 'CA'), 'city-counts must emit slug: "mission-viejo-ca"');
    assert(!rCounts.json.data.some(c => c.slug === 'mission-viejo'), 'city-counts must not emit state-less slug');

    const rCityState = await requestJson(baseUrl, 'GET', '/api/v1/public/local-merchants?city_slug=mission-viejo-ca');
    assert.strictEqual(rCityState.status, 200);
    assert(Array.isArray(rCityState.json.data) && rCityState.json.data.some(m => m.id === id1), 'local-merchants?city_slug=mission-viejo-ca must return Mission Viejo, CA store');
    const rWrongState = await requestJson(baseUrl, 'GET', '/api/v1/public/local-merchants?city_slug=mission-viejo-tx');
    assert.strictEqual(rWrongState.status, 200);
    assert(!rWrongState.json.data.some(m => m.id === id1), 'local-merchants?city_slug=mission-viejo-tx must exclude Mission Viejo, CA store');

    console.log('  ✓ E2E-4: Public API projection, city+state endpoints & SSR store-page HTML confirmed clean 4-layer live SEO');

    // E2E-5: Real No-Website Business (Yelp/Maps Grounded Google Search Fallback) + Same-City Slug Disambiguation
    const rNoWeb = await requestJson(baseUrl, 'POST', '/api/v1/admin/merchants/presetup', {
      headers: adminHeaders,
      body: {
        business_name: 'Juicy Way',
        business_category: 'Cafes, Bakery & Desserts',
        welcome_offer_text: '10% Off Smoothies & Fresh Juices',
        address: '26032 Marguerite Pkwy',
        city: 'Mission Viejo',
        state: 'CA',
        zip: '92692',
        website: '',
        review_url: 'https://www.yelp.com/biz/juicy-way-mission-viejo',
        is_hidden: true
      }
    });
    assert.strictEqual(rNoWeb.status, 200, 'No-website Pre-Setup create failed: ' + rNoWeb.raw);
    const idNoWeb = rNoWeb.json.data.id;
    createdMerchantIds.push(idNoWeb);

    const [rowNoWeb] = await sql`
      SELECT slug, promo_description, seo_niche_headline, seo_summary, seo_keywords, seo_enrichment_status, seo_source_url
      FROM "Merchant" WHERE id = ${idNoWeb}
    `;
    assert.strictEqual(rowNoWeb.seo_enrichment_status, 'enriched', `Expected no-website real store to enrich via Google/Yelp search, got ${rowNoWeb.seo_enrichment_status}`);
    assert(rowNoWeb.seo_niche_headline && rowNoWeb.seo_niche_headline.length >= 6);
    assert(Array.isArray(rowNoWeb.seo_keywords) && rowNoWeb.seo_keywords.length >= 3);
    assert(rowNoWeb.promo_description && rowNoWeb.promo_description.length >= 35, 'Empty bio auto-populated cleanly from verified search');
    console.log(`  ✓ E2E-5: No-website real Yelp/Maps store enriched via Google Search grounding -> "${rowNoWeb.seo_niche_headline}" | tags: [${rowNoWeb.seo_keywords.slice(0, 4).join(', ')}]`);

    // E2E-6: Multi-location franchise same-city slug disambiguation (irvine, irvine-2)
    const rSlug1 = await requestJson(baseUrl, 'POST', '/api/v1/admin/merchants/presetup', {
      headers: adminHeaders,
      body: {
        business_name: 'Dev E2E Franchise Cafe',
        business_category: 'Cafes, Bakery & Desserts',
        welcome_offer_text: '10% Off',
        address: '10 Main St',
        city: 'Mission Viejo',
        state: 'CA',
        zip: '92691',
        website: '',
        is_hidden: true
      }
    });
    createdMerchantIds.push(rSlug1.json.data.id);
    const rSlug2 = await requestJson(baseUrl, 'POST', '/api/v1/admin/merchants/presetup', {
      headers: adminHeaders,
      body: {
        business_name: 'Dev E2E Franchise Cafe',
        business_category: 'Cafes, Bakery & Desserts',
        welcome_offer_text: '10% Off',
        address: '20 Spectrum Dr',
        city: 'Irvine',
        state: 'CA',
        zip: '92618',
        website: '',
        is_hidden: true
      }
    });
    createdMerchantIds.push(rSlug2.json.data.id);
    const rSlug3 = await requestJson(baseUrl, 'POST', '/api/v1/admin/merchants/presetup', {
      headers: adminHeaders,
      body: {
        business_name: 'Dev E2E Franchise Cafe',
        business_category: 'Cafes, Bakery & Desserts',
        welcome_offer_text: '10% Off',
        address: '30 Culver Dr',
        city: 'Irvine',
        state: 'CA',
        zip: '92606',
        website: '',
        is_hidden: true
      }
    });
    createdMerchantIds.push(rSlug3.json.data.id);
    assert.strictEqual(rSlug1.json.data.slug, 'dev-e2e-franchise-cafe');
    assert.strictEqual(rSlug2.json.data.slug, 'dev-e2e-franchise-cafe-irvine');
    assert.strictEqual(rSlug3.json.data.slug, 'dev-e2e-franchise-cafe-irvine-2');
    console.log('  ✓ E2E-6: Franchise slug disambiguation verified -> dev-e2e-franchise-cafe, -irvine, -irvine-2');

  } finally {
    for (const id of createdMerchantIds) {
      await sql`DELETE FROM "ContractorMerchantAttribution" WHERE merchant_id = ${id}`.catch(() => {});
      await sql`DELETE FROM "QrCode" WHERE merchant_id = ${id}`.catch(() => {});
      await sql`DELETE FROM "Campaign" WHERE merchant_id = ${id}`.catch(() => {});
      await sql`DELETE FROM "MerchantLocation" WHERE merchant_id = ${id}`.catch(() => {});
      await sql`DELETE FROM "MerchantUser" WHERE merchant_id = ${id}`.catch(() => {});
      await sql`DELETE FROM "Merchant" WHERE id = ${id}`.catch(() => {});
    }
    server.close();
    console.log('  🧹 Cleaned up Dev DB temporary test rows.');
  }

  console.log('\n🎉 ALL AUTOMATED WEBSITE-TO-SEO ENRICHMENT CHECKS PASSED!\n');
})().catch((err) => {
  console.error('\n❌ TEST SUITE FAILED:', err);
  process.exit(1);
});
