/**
 * backend/api/_seo-enrichment.js
 *
 * Automated Website-to-SEO Enrichment Engine (Option 1: Gemini Flash + URL Context + Fallback).
 * Reads a merchant's official website + key service/menu subpages once upon Pre-Setup creation,
 * Application approval, unhide, or backfill, extracting grounded real-world services, headline,
 * and search summary while safely falling back to our existing category SEO engine if blocked.
 */

const cheerio = require('cheerio');

const DEFAULT_GEMINI_MODEL = process.env.GEMINI_SEO_MODEL || 'gemini-3.5-flash-lite';
const COOLDOWN_MS = 180 * 24 * 60 * 60 * 1000; // 180 days

const SOCIAL_OR_DIRECTORY_HOSTS = new Set([
  'instagram.com', 'facebook.com', 'fb.com', 'fb.me', 'yelp.com', 'tiktok.com',
  'twitter.com', 'x.com', 'linkedin.com', 'youtube.com', 'youtu.be',
  'google.com', 'goo.gl', 'g.page', 'maps.google.com', 'maps.app.goo.gl',
  'linktr.ee', 'linktree.com', 'threads.net', 'pinterest.com', 'pin.it',
  'nextdoor.com', 'tripadvisor.com', 'bbb.org', 'perkfinity.net'
]);

const BLOCKED_OR_PARKED_RE = /\b(access denied|just a moment|checking your browser|attention required|enable javascript and cookies|cf-browser-verification|403 forbidden|404 not found|domain is for sale|buy this domain|this domain may be for sale|coming soon|under construction|parked free|hugedomains|godaddy\.com\/domainsearch|captcha)\b/i;

const BANNED_OUTPUT_RE = /\b(cloudflare|access denied|403 forbidden|404 not found|just a moment|captcha|enable javascript|domain is for sale|coming soon|under construction|lorem ipsum|example\.com)\b/i;

const SUBPAGE_INTENT_RE = /\b(service|services|treatment|treatments|cosmetic|menu|menus|order|food|catering|kitchen|pizza|cuisine|procedure|procedures|specialt|specialties|product|products|pricing|about|care|aesthetic|laser|dental|facial|package)\b/i;
const SUBPAGE_SKIP_RE = /\.(pdf|jpg|jpeg|png|gif|webp|svg|mp4|zip)(\?|#|$)|\/(login|signin|sign-in|cart|checkout|account|privacy|terms|cookie|wp-admin|wp-login|tel:|mailto:)/i;

function isPrivateHost(hostname) {
  const h = String(hostname || '').toLowerCase().trim();
  if (!h || h === 'localhost' || h === '::1' || h.endsWith('.local') || h.endsWith('.internal')) return true;
  if (/^127\./.test(h) || /^10\./.test(h) || /^192\.168\./.test(h) || /^169\.254\./.test(h)) return true;
  const m172 = h.match(/^172\.(\d+)\./);
  if (m172 && parseInt(m172[1], 10) >= 16 && parseInt(m172[1], 10) <= 31) return true;
  if (/^\d+\.\d+\.\d+\.\d+$/.test(h)) return true; // disallow raw IPv4 hosts
  return false;
}

/**
 * Normalize a raw website string into a clean https:// URL, or null if empty,
 * invalid, private/localhost, Perkfinity itself, or a social/review directory profile.
 */
function normalizeMerchantWebsite(rawUrl) {
  if (!rawUrl || typeof rawUrl !== 'string') return null;
  let cleaned = rawUrl.trim();
  if (!cleaned || /^n\/?a$/i.test(cleaned) || /^none$/i.test(cleaned)) return null;
  if (/^(mailto:|tel:|javascript:)/i.test(cleaned)) return null;
  if (!/^https?:\/\//i.test(cleaned)) cleaned = 'https://' + cleaned;
  try {
    const parsed = new URL(cleaned);
    if (!['http:', 'https:'].includes(parsed.protocol)) return null;
    const host = parsed.hostname.toLowerCase().replace(/^www\./, '');
    if (!host || !host.includes('.') || isPrivateHost(host)) return null;
    for (const blocked of SOCIAL_OR_DIRECTORY_HOSTS) {
      if (host === blocked || host.endsWith('.' + blocked)) return null;
    }
    parsed.protocol = 'https:';
    parsed.hash = '';
    return parsed.toString().replace(/\/+$/, '') || `https://${parsed.hostname}`;
  } catch {
    return null;
  }
}

/**
 * Fetch the homepage directly (lightweight, best-effort) to extract visible text
 * and discover up to 2 high-signal same-origin service/menu subpages.
 */
async function discoverSubpagesAndText(homepageUrl, timeoutMs = 4500) {
  const result = { homepageUrl, subpages: [], fallbackText: '', reachable: false, blocked: false };
  if (!homepageUrl) return result;
  try {
    const res = await fetch(homepageUrl, {
      redirect: 'follow',
      headers: {
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8'
      },
      signal: AbortSignal.timeout(timeoutMs)
    });
    if (!res.ok) {
      result.blocked = res.status === 401 || res.status === 403 || res.status === 429;
      return result;
    }
    const ct = (res.headers.get('content-type') || '').toLowerCase();
    if (ct && !ct.includes('text/html') && !ct.includes('application/xhtml')) return result;

    const html = await res.text();
    const $ = cheerio.load(html);
    $('script, style, noscript, svg, iframe').remove();

    const title = ($('title').text() || '').replace(/\s+/g, ' ').trim();
    const metaDesc = ($('meta[name="description"]').attr('content') || '').replace(/\s+/g, ' ').trim();
    const bodyText = ($('body').text() || '').replace(/\s+/g, ' ').trim();
    const combined = [title, metaDesc, bodyText].filter(Boolean).join(' — ');

    if (BLOCKED_OR_PARKED_RE.test(combined.slice(0, 1200))) {
      result.blocked = true;
      return result;
    }

    result.reachable = true;
    result.fallbackText = combined.slice(0, 4500);

    const originHost = new URL(homepageUrl).hostname.replace(/^www\./, '');
    const seen = new Set([homepageUrl.replace(/\/+$/, '')]);
    const candidates = [];

    $('a[href]').each((_, el) => {
      if (candidates.length >= 12) return;
      const href = ($(el).attr('href') || '').trim();
      const label = ($(el).text() || '').replace(/\s+/g, ' ').trim();
      if (!href || SUBPAGE_SKIP_RE.test(href)) return;
      if (!SUBPAGE_INTENT_RE.test(`${href} ${label}`)) return;
      try {
        const abs = new URL(href, homepageUrl);
        if (!['http:', 'https:'].includes(abs.protocol)) return;
        const h = abs.hostname.toLowerCase().replace(/^www\./, '');
        if (h !== originHost) return;
        abs.hash = '';
        const cleanAbs = abs.toString().replace(/\/+$/, '');
        if (seen.has(cleanAbs)) return;
        seen.add(cleanAbs);
        const priority = /\b(service|treatment|menu|cosmetic|procedure)\b/i.test(`${href} ${label}`) ? 0 : 1;
        candidates.push({ url: cleanAbs, priority });
      } catch {
        // ignore invalid href
      }
    });

    candidates.sort((a, b) => a.priority - b.priority);
    result.subpages = candidates.slice(0, 2).map(c => c.url);
    return result;
  } catch {
    return result;
  }
}

function parseJsonPayload(rawText) {
  if (!rawText || typeof rawText !== 'string') return null;
  let cleaned = rawText.trim()
    .replace(/^```(?:json)?\s*/i, '')
    .replace(/\s*```$/i, '')
    .trim();
  const start = cleaned.indexOf('{');
  const end = cleaned.lastIndexOf('}');
  if (start === -1 || end === -1 || end <= start) return null;
  cleaned = cleaned.slice(start, end + 1);
  try {
    return JSON.parse(cleaned);
  } catch {
    return null;
  }
}

function sanitizeOutputText(val, maxLen) {
  return String(val || '')
    .replace(/\s+/g, ' ')
    .replace(/^["']+|["']+$/g, '')
    .trim()
    .slice(0, maxLen)
    .trim();
}

/**
 * Validate and sanitize structured Gemini output. Rejects low-confidence,
 * error/block text, thin summaries, or empty service lists.
 */
function validateEnrichmentResult(parsed, merchant = {}) {
  if (!parsed || typeof parsed !== 'object') {
    return { ok: false, reason: 'invalid_json' };
  }
  const conf = String(parsed.confidence || '').toLowerCase().trim();
  if (conf === 'low') {
    return { ok: false, reason: 'low_confidence' };
  }

  let nicheHeadline = sanitizeOutputText(parsed.niche_headline, 72);
  let seoSummary = sanitizeOutputText(parsed.seo_summary, 260);
  const rawServices = Array.isArray(parsed.services) ? parsed.services : [];

  if (!nicheHeadline || nicheHeadline.length < 6 || BANNED_OUTPUT_RE.test(nicheHeadline)) {
    return { ok: false, reason: 'bad_headline' };
  }
  if (!seoSummary || seoSummary.length < 35 || BANNED_OUTPUT_RE.test(seoSummary)) {
    return { ok: false, reason: 'bad_summary' };
  }

  // Strip city or merchant name if accidentally leaked into headline
  const city = String(merchant.city || '').trim();
  if (city) {
    const escCity = city.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    nicheHeadline = nicheHeadline.replace(new RegExp(`\\s+(?:in|near|at)\\s+${escCity}\\b.*$`, 'i'), '').trim();
  }

  const seen = new Set();
  const services = [];
  for (const item of rawServices) {
    const cleanKw = sanitizeOutputText(item, 48).replace(/[.,;:|]+$/g, '').trim();
    if (!cleanKw || cleanKw.length < 2) continue;
    if (BANNED_OUTPUT_RE.test(cleanKw)) continue;
    const key = cleanKw.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    services.push(cleanKw);
    if (services.length >= 10) break;
  }

  if (services.length < 2) {
    return { ok: false, reason: 'insufficient_services' };
  }

  return {
    ok: true,
    niche_headline: nicheHeadline,
    seo_summary: seoSummary,
    services,
    confidence: conf || 'medium'
  };
}

/**
 * Call Gemini 3.5 Flash-Lite with URL Context (+ optional direct fallback text)
 * to extract grounded service keywords, search headline, and factual summary.
 */
async function extractSeoWithGemini({ merchant, urls, fallbackText = '', apiKey, model = DEFAULT_GEMINI_MODEL, timeoutMs = 12000 }) {
  if (!apiKey) return { ok: false, reason: 'missing_api_key' };
  const targetUrls = (Array.isArray(urls) ? urls : [urls]).filter(Boolean).slice(0, 3);
  if (!targetUrls.length) return { ok: false, reason: 'no_urls' };

  const isOnlineOnly = merchant?.business_presence === 'online' && !merchant?.city;
  const locationContext = isOnlineOnly
    ? 'Online / nationwide store'
    : [merchant?.city, merchant?.state].filter(Boolean).join(', ') || 'Southern California';

  const urlListBlock = targetUrls.map(u => `- ${u}`).join('\n');
  const fallbackBlock = (fallbackText && fallbackText.length >= 250)
    ? `\nDirect homepage text snippet (use alongside the live URL(s) above):\n"""\n${fallbackText.slice(0, 3200)}\n"""\n`
    : '';

  const prompt = [
    `Inspect the official business website URL(s) below for "${merchant?.business_name || 'this business'}" (${locationContext}; listed category: "${merchant?.business_category || 'Local Business'}"):`,
    urlListBlock,
    fallbackBlock,
    `Strictly output ONLY a raw JSON object (no markdown fences, no commentary) with these exact keys:`,
    `1. "niche_headline": concise 4-8 word consumer search specialty label that leads with the broad high-volume local offering most people search (e.g., "Pizza", "Auto Repair", "Med Spa", "Dentist") paired with any differentiating cuisine, dietary, or specialty modifiers explicitly stated on the website (e.g., "Pizza, Halal & Persian Food & Cafe" or "Auto Repair, Brakes & European Car Service"). Do NOT include the business name, city, or prices/discounts.`,
    `2. "seo_summary": 1-2 factual sentences, max 235 characters total, where the FIRST sentence is <= 105 characters and explicitly names both their broad core category/offerings and their key specialties from the site (if multi-location, focus on "${locationContext}"). No hype ("Welcome to", "Premier", "Call today"), no invented discounts or claims.`,
    `3. "services": array of 8-10 concrete grounded search terms from the site combining: (a) 3-4 broad high-volume generic terms locals type or ask AI for (e.g., "pizza", "pizza restaurant", "cafe", "lunch specials", "brake repair") AND (b) 4-6 specific niche/specialty terms explicitly stated on the site (e.g., "Persian pizza", "halal sandwiches", "synthetic oil change", "Botox & Dysport"). Never invent offerings not present on the site.`,
    `4. "confidence": "high" | "medium" | "low". Set "low" if the website is blocked, parked, under construction, returns an error, or cannot be read.`
  ].join('\n');

  const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent`;
  const res = await fetch(endpoint, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'x-goog-api-key': apiKey
    },
    body: JSON.stringify({
      contents: [{ role: 'user', parts: [{ text: prompt }] }],
      tools: [{ urlContext: {} }],
      generationConfig: { temperature: 0.1 }
    }),
    signal: AbortSignal.timeout(timeoutMs)
  });

  if (!res.ok) {
    const errSnippet = await res.text().catch(() => '');
    return { ok: false, reason: `gemini_http_${res.status}`, detail: errSnippet.slice(0, 200) };
  }

  const data = await res.json();
  const candidate = data?.candidates?.[0];
  const urlMeta = candidate?.urlContextMetadata?.urlMetadata || [];
  const urlContextSucceeded = Array.isArray(urlMeta) && urlMeta.some(u => u.urlRetrievalStatus === 'URL_RETRIEVAL_STATUS_SUCCESS');
  const hasUsableFallbackText = typeof fallbackText === 'string' && fallbackText.length >= 250;

  // Anti-hallucination guard: never accept output if neither URL Context nor direct fetch actually read the page
  if (!urlContextSucceeded && !hasUsableFallbackText) {
    return { ok: false, reason: 'site_unreadable' };
  }

  const textOut = (candidate?.content?.parts || []).map(p => p.text || '').join('\n').trim();
  const parsed = parseJsonPayload(textOut);
  return validateEnrichmentResult(parsed, merchant);
}

/**
 * End-to-end safe merchant SEO enrichment runner.
 * Never throws upstream — records 'enriched', 'fallback', or 'skipped' in DB cleanly.
 */
async function enrichMerchantSeo(sql, merchantId, opts = {}) {
  if (!sql || !merchantId) return { status: 'skipped', reason: 'missing_args' };
  const timeoutMs = opts.timeoutMs || 10000;
  const force = Boolean(opts.force);

  try {
    const [m] = await sql`
      SELECT m.id, m.business_name, m.business_category, m.business_presence, m.website,
             m.promo_description, m.application_status, m.billing_status, m.status, m.is_hidden,
             m.seo_niche_headline, m.seo_summary, m.seo_keywords,
             m.seo_enrichment_status, m.seo_enriched_at, m.seo_source_url,
             l.city, l.state
      FROM "Merchant" m
      LEFT JOIN "MerchantLocation" l ON l.merchant_id = m.id AND l.is_active = true
      WHERE m.id = ${merchantId}
      LIMIT 1
    `;
    if (!m) return { status: 'skipped', reason: 'not_found' };

    const bs = String(m.billing_status || '').toLowerCase();
    if (m.business_name === '[Deleted]' || m.application_status === 'declined' || bs === 'deleted' || bs === 'cancelled') {
      return { status: 'skipped', reason: 'inactive_merchant' };
    }

    const normalizedUrl = normalizeMerchantWebsite(m.website);
    if (!normalizedUrl) {
      await sql`
        UPDATE "Merchant"
        SET seo_enrichment_status = 'skipped',
            seo_enriched_at = NOW(),
            updated_at = NOW()
        WHERE id = ${merchantId}
      `;
      return { status: 'skipped', reason: 'no_valid_website' };
    }

    // Cooldown check: skip re-fetching if same source URL already enriched within 180 days
    if (!force && m.seo_enrichment_status === 'enriched' && m.seo_source_url === normalizedUrl && m.seo_enriched_at) {
      const ageMs = Date.now() - new Date(m.seo_enriched_at).getTime();
      if (ageMs < COOLDOWN_MS) {
        return { status: 'cached', sourceUrl: normalizedUrl };
      }
    }

    const apiKey = opts.apiKey !== undefined ? opts.apiKey : process.env.GEMINI_API_KEY;
    const customExtractor = opts.geminiFn;
    if (!customExtractor && (!apiKey || process.env.NODE_ENV === 'test')) {
      await sql`
        UPDATE "Merchant"
        SET seo_enrichment_status = 'pending',
            seo_source_url = ${normalizedUrl},
            updated_at = NOW()
        WHERE id = ${merchantId}
      `;
      return { status: 'pending', reason: 'no_api_key_or_test_env' };
    }

    const discovery = opts.discoveryFn
      ? await opts.discoveryFn(normalizedUrl)
      : await discoverSubpagesAndText(normalizedUrl, Math.min(4000, Math.floor(timeoutMs * 0.45)));

    if (discovery.blocked && !discovery.fallbackText && (!discovery.subpages || discovery.subpages.length === 0)) {
      await sql`
        UPDATE "Merchant"
        SET seo_enrichment_status = 'fallback',
            seo_enriched_at = NOW(),
            seo_source_url = ${normalizedUrl},
            updated_at = NOW()
        WHERE id = ${merchantId}
      `;
      return { status: 'fallback', reason: 'site_blocked_or_parked', sourceUrl: normalizedUrl };
    }

    const targetUrls = [normalizedUrl, ...(discovery.subpages || [])].slice(0, 3);
    const geminiTimeout = Math.max(4000, timeoutMs - 2000);
    const result = customExtractor
      ? await customExtractor({ merchant: m, urls: targetUrls, fallbackText: discovery.fallbackText || '', apiKey })
      : await extractSeoWithGemini({
          merchant: m,
          urls: targetUrls,
          fallbackText: discovery.fallbackText || '',
          apiKey,
          model: opts.model || DEFAULT_GEMINI_MODEL,
          timeoutMs: geminiTimeout
        });

    if (!result || !result.ok) {
      await sql`
        UPDATE "Merchant"
        SET seo_enrichment_status = 'fallback',
            seo_enriched_at = NOW(),
            seo_source_url = ${normalizedUrl},
            updated_at = NOW()
        WHERE id = ${merchantId}
      `;
      return { status: 'fallback', reason: result?.reason || 'enrichment_rejected', sourceUrl: normalizedUrl };
    }

    await sql`
      UPDATE "Merchant"
      SET seo_niche_headline = ${result.niche_headline},
          seo_summary = ${result.seo_summary},
          seo_keywords = ${result.services},
          seo_enrichment_status = 'enriched',
          seo_enriched_at = NOW(),
          seo_source_url = ${normalizedUrl},
          promo_description = CASE
            WHEN COALESCE(TRIM(promo_description), '') = '' THEN ${result.seo_summary}
            ELSE promo_description
          END,
          updated_at = NOW()
      WHERE id = ${merchantId}
    `;

    return {
      status: 'enriched',
      sourceUrl: normalizedUrl,
      niche_headline: result.niche_headline,
      seo_summary: result.seo_summary,
      services: result.services
    };
  } catch (err) {
    console.warn(`[AutoSEO] Non-fatal enrichment warning for ${merchantId}:`, err?.message || err);
    try {
      await sql`
        UPDATE "Merchant"
        SET seo_enrichment_status = COALESCE(seo_enrichment_status, 'fallback'),
            seo_enriched_at = COALESCE(seo_enriched_at, NOW()),
            updated_at = NOW()
        WHERE id = ${merchantId}
      `;
    } catch {}
    return { status: 'fallback', reason: 'error', error: err?.message || String(err) };
  }
}

module.exports = {
  DEFAULT_GEMINI_MODEL,
  normalizeMerchantWebsite,
  discoverSubpagesAndText,
  parseJsonPayload,
  validateEnrichmentResult,
  extractSeoWithGemini,
  enrichMerchantSeo
};
