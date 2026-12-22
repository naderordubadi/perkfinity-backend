/**
 * backend/api/lib/_merchant-slug.js
 *
 * Permanent, unique SEO slug assignment & shared IndexNow notifier for Merchant pages.
 * - Assigns permanent slugs on creation/backfill:
 *     1st store:  broken-yolk-cafe
 *     2nd store:  broken-yolk-cafe-irvine  (when city is present & not already trailing)
 *     3rd+ store: broken-yolk-cafe-irvine-2, broken-yolk-cafe-irvine-3, ...
 *   (Online/no-city or already-suffixed names use -2, -3, ...)
 * - Keeps existing store URLs permanent so closing/deleting another franchise location
 *   never shifts an indexed store's Google URL.
 * - Provides one shared, city-based IndexNow notifier across API routes, crons, and webhooks.
 */

const INDEXNOW_KEY = '4f8b2e9c7a1d6035b8e4c2a9f1d7063e';
const INDEXNOW_KEY_LOCATION = `https://www.perkfinity.net/${INDEXNOW_KEY}.txt`;

function slugifySeo(text) {
  if (!text) return '';
  return String(text)
    .toLowerCase()
    .trim()
    .replace(/['’]/g, '')
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');
}

/**
 * Computes the next available unique slug for a merchant against live DB rows.
 */
async function computeUniqueMerchantSlug(sql, { merchantId = null, businessName = '', city = '' } = {}) {
  const cleanName = String(businessName || '').trim();
  if (!cleanName || cleanName === '[Deleted]') return null;

  let base = slugifySeo(cleanName);
  if (!base) {
    base = merchantId ? `store-${slugifySeo(String(merchantId).slice(0, 8))}` : 'store';
  }

  const cleanCity = String(city || '').split(',')[0].trim();
  const citySlug = slugifySeo(cleanCity);
  const existingRows = merchantId
    ? await sql`
        SELECT slug FROM "Merchant"
        WHERE slug IS NOT NULL
          AND id != ${merchantId}
          AND (slug = ${base} OR slug LIKE ${base + '-%'})
      `
    : await sql`
        SELECT slug FROM "Merchant"
        WHERE slug IS NOT NULL
          AND (slug = ${base} OR slug LIKE ${base + '-%'})
      `;

  const taken = new Set(existingRows.map(r => String(r.slug || '').toLowerCase()).filter(Boolean));
  if (!taken.has(base)) return base;

  const hasDistinctCity = Boolean(citySlug && base !== citySlug && !base.endsWith(`-${citySlug}`));
  const cityCandidate = hasDistinctCity ? `${base}-${citySlug}` : null;
  if (cityCandidate && !taken.has(cityCandidate)) {
    return cityCandidate;
  }

  const numberedPrefix = cityCandidate || base;
  let counter = 2;
  while (taken.has(`${numberedPrefix}-${counter}`)) {
    counter++;
  }
  return `${numberedPrefix}-${counter}`;
}

/**
 * Ensures a merchant row has a permanent unique slug persisted on "Merchant".slug.
 * Clears slug = NULL if merchant is deleted.
 */
async function ensureMerchantSlug(sql, merchantId, opts = {}) {
  if (!sql || !merchantId) return null;
  const forceRecalculate = Boolean(opts.forceRecalculate);

  const [m] = await sql`
    SELECT m.id, m.slug, m.business_name, m.billing_status, l.city
    FROM "Merchant" m
    LEFT JOIN "MerchantLocation" l ON l.merchant_id = m.id AND l.is_active = true
    WHERE m.id = ${merchantId}
    LIMIT 1
  `;
  if (!m) return null;

  if (!m.business_name || m.business_name === '[Deleted]' || String(m.billing_status || '').toLowerCase() === 'deleted') {
    if (m.slug !== null) {
      await sql`UPDATE "Merchant" SET slug = NULL WHERE id = ${merchantId}`;
    }
    return null;
  }

  if (m.slug && !forceRecalculate) {
    return m.slug;
  }

  for (let attempt = 0; attempt < 3; attempt++) {
    const nextSlug = await computeUniqueMerchantSlug(sql, {
      merchantId,
      businessName: m.business_name,
      city: opts.city !== undefined ? opts.city : (m.city || '')
    });
    if (!nextSlug) return m.slug || null;
    if (nextSlug === m.slug) return m.slug;
    try {
      await sql`UPDATE "Merchant" SET slug = ${nextSlug} WHERE id = ${merchantId}`;
      return nextSlug;
    } catch (err) {
      const msg = String(err?.message || '');
      if (!/unique|duplicate/i.test(msg) || attempt === 2) throw err;
    }
  }
  return m.slug || null;
}

async function pingIndexNowUrls(urls) {
  if (!Array.isArray(urls) || urls.length === 0) return;
  if (process.env.NODE_ENV === 'test' || process.env.DISABLE_INDEXNOW === 'true') return;
  if (!process.env.VERCEL && process.env.NODE_ENV !== 'production') return;

  const uniqueUrls = [...new Set(urls.filter(Boolean))];
  if (uniqueUrls.length === 0) return;

  try {
    await fetch('https://api.indexnow.org/indexnow', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json; charset=utf-8' },
      body: JSON.stringify({
        host: 'www.perkfinity.net',
        key: INDEXNOW_KEY,
        keyLocation: INDEXNOW_KEY_LOCATION,
        urlList: uniqueUrls
      }),
      signal: AbortSignal.timeout(1800)
    });
  } catch (err) {
    console.warn('[IndexNow] Non-fatal ping warning:', err?.message || err);
  }
}

function buildMerchantIndexNowUrls({ slug, businessName, businessPresence, city, state }) {
  const storeSlug = slug || slugifySeo(businessName);
  if (!storeSlug) return [];

  const urls = [`https://www.perkfinity.net/store/${storeSlug}`];
  const isOnlineOnly = businessPresence === 'online';
  if (!isOnlineOnly) {
    urls.push('https://www.perkfinity.net/localperks');
    urls.push('https://www.perkfinity.net/locations');
    const cleanCity = String(city || '').split(',')[0].trim();
    const citySlug = slugifySeo(cleanCity);
    const stateSlug = slugifySeo(String(state || 'CA').trim()) || 'ca';
    if (citySlug && !citySlug.endsWith('-county')) {
      urls.push(`https://www.perkfinity.net/deals/${citySlug}-${stateSlug}`);
    }
  }
  if (isOnlineOnly || businessPresence === 'hybrid') {
    urls.push('https://www.perkfinity.net/codes');
  }
  return [...new Set(urls)];
}

async function notifyIndexNowForMerchant(sql, merchantId, opts = {}) {
  if (!sql || !merchantId) return;
  if (process.env.NODE_ENV === 'test' || process.env.DISABLE_INDEXNOW === 'true') return;
  if (!process.env.VERCEL && process.env.NODE_ENV !== 'production') return;

  try {
    const [m] = await sql`
      SELECT m.slug, m.business_name, m.business_presence, m.is_hidden, m.account_blocked,
             m.application_status, m.billing_status, l.city, l.state
      FROM "Merchant" m
      LEFT JOIN "MerchantLocation" l ON l.merchant_id = m.id AND l.is_active = true
      WHERE m.id = ${merchantId}
      LIMIT 1
    `;
    if (!m) return;
    if (!opts.allowHidden) {
      if (!m.business_name || m.business_name === '[Deleted]') return;
      if (m.is_hidden || m.account_blocked) return;
      if (m.application_status && m.application_status !== 'approved') return;
      if (String(m.billing_status || '').toLowerCase() === 'deleted') return;
    }

    const storeSlug = opts.overrideSlug || m.slug || slugifySeo(m.business_name);
    if (!storeSlug) return;

    const urlList = buildMerchantIndexNowUrls({
      slug: storeSlug,
      businessName: m.business_name,
      businessPresence: m.business_presence,
      city: m.city,
      state: m.state
    });
    await pingIndexNowUrls(urlList);
  } catch (err) {
    console.warn('[IndexNow] Non-fatal merchant ping warning:', err?.message || err);
  }
}

module.exports = {
  INDEXNOW_KEY,
  INDEXNOW_KEY_LOCATION,
  slugifySeo,
  computeUniqueMerchantSlug,
  ensureMerchantSlug,
  pingIndexNowUrls,
  buildMerchantIndexNowUrls,
  notifyIndexNowForMerchant
};
