/**
 * backend/api/_seo-enrichment.js
 *
 * Automated Merchant SEO & AI-Search Enrichment Engine:
 *  - Primary Path: Gemini Flash-Lite + URL Context + direct homepage/subpage scrape when an official website exists.
 *  - Automatic Grounded Search Fallback: Gemini Flash-Lite + Google Search Grounding (`googleSearch: {}`)
 *    verifying Google Maps, Yelp, and public business profiles using exact Business Name + Address + City + State
 *    + Phone + Review/Social URL whenever a merchant has no website, uses Instagram/Yelp/Maps only, or has a
 *    Cloudflare/bot-blocked website.
 *  - Strict Anti-Hallucination Guard: Rejects ungrounded or mismatched-location results cleanly to `'fallback'`
 *    and never overwrites a custom `promo_description` written by the merchant.
 */

const cheerio = require('cheerio');

const DEFAULT_GEMINI_MODEL = process.env.GEMINI_SEO_MODEL || 'gemini-3.5-flash-lite';
const COOLDOWN_MS = 180 * 24 * 60 * 60 * 1000; // 180 days

const SOCIAL_OR_DIRECTORY_HOSTS = new Set([
  'instagram.com', 'facebook.com', 'fb.com', 'fb.me', 'yelp.com', 'tiktok.com',
  'twitter.com', 'x.com', 'linkedin.com', 'youtube.com', 'youtu.be',
  'google.com', 'goo.gl', 'g.page', 'maps.google.com', 'maps.app.goo.gl',
  'linktr.ee', 'linktree.com', 'threads.net', 'pinterest.com', 'pin.it',
  'nextdoor.com', 'tripadvisor.com', 'bbb.org', 'perkfinity.net',
  'doordash.com', 'ubereats.com', 'postmates.com', 'grubhub.com', 'seamless.com', 'slicelife.com'
]);

const BLOCKED_OR_PARKED_RE = /\b(access denied|just a moment|checking your browser|attention required|enable javascript and cookies|cf-browser-verification|403 forbidden|404 not found|domain is for sale|buy this domain|this domain may be for sale|coming soon|under construction|parked free|hugedomains|godaddy\.com\/domainsearch|captcha)\b/i;

const BANNED_OUTPUT_RE = /\b(cloudflare|access denied|403 forbidden|404 not found|just a moment|captcha|enable javascript|domain is for sale|coming soon|under construction|lorem ipsum|example\.com)\b/i;

const RAW_DROPDOWN_CATEGORY_RE = /^(?:restaurants?\s*&\s*dining|cafes?,?\s*bakery\s*&\s*desserts?|bakery\s*&\s*desserts?|cafes|grocery\s*&\s*gourmet\s*market|hair\s*&\s*barber\s*shops?|beauty,?\s*spa\s*&\s*wellness|fitness\s*&\s*movement|education\s*&\s*learning|health\s*&\s*medical|retail\s*&\s*boutiques?|professional\s*&\s*financial|home,?\s*auto\s*&\s*trade|pet\s*care\s*&\s*services?|entertainment\s*&\s*recreation|photography\s*&\s*creative|online\s*shopping\s*&\s*brand\s*perks|local\s*dining\s*&\s*retail|other)$/i;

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
 * Normalize any public external http/https URL (including Yelp, Google Maps, Instagram, ordering links)
 * while still rejecting localhost/private IPs and perkfinity.net.
 */
function normalizePublicProfileUrl(rawUrl) {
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
    if (host === 'perkfinity.net' || host.endsWith('.perkfinity.net')) return null;
    parsed.protocol = 'https:';
    parsed.hash = '';
    return parsed.toString().replace(/\/+$/, '') || `https://${parsed.hostname}`;
  } catch {
    return null;
  }
}

function buildEnrichmentSourceKey(merchant, normalizedWebsite) {
  if (normalizedWebsite) return normalizedWebsite;
  const normOrderWebsite = normalizeMerchantWebsite(merchant?.order_url);
  if (normOrderWebsite) return normOrderWebsite;
  const rev = normalizePublicProfileUrl(merchant?.review_url);
  if (rev) return `search:${rev}`;
  const socialSite = normalizePublicProfileUrl(merchant?.website);
  if (socialSite) return `search:${socialSite}`;
  const ord = normalizePublicProfileUrl(merchant?.order_url);
  if (ord) return `search:${ord}`;
  const cleanName = String(merchant?.business_name || '').trim().toLowerCase();
  const cleanCity = String(merchant?.city || '').split(',')[0].trim().toLowerCase();
  const cleanState = String(merchant?.state || '').trim().toLowerCase();
  return `search:${cleanName}|${cleanCity}|${cleanState}`;
}

/**
 * Lightweight, polite public metadata lookup (OpenStreetMap Nominatim extratags + public HTTP 200 OpenGraph/JSON-LD)
 * for merchants without an official website or when AI Studio Free Tier returns 429 on googleSearch.
 * Never bypasses 401/403/429 or anti-bot pages.
 */
async function discoverOpenDataAndProfileContext(merchant, timeoutMs = 3500) {
  const facts = [];
  let discoveredWebsite = null;
  const bName = String(merchant?.business_name || '').trim();
  const cleanCity = String(merchant?.city || '').split(',')[0].trim();
  const cleanState = String(merchant?.state || '').trim();

  // 1. Polite OpenStreetMap Nominatim POI lookup for public tags (cuisine, shop, specialty, official website)
  if (bName && cleanCity && merchant?.business_presence !== 'online') {
    try {
      const q = [bName, cleanCity, cleanState].filter(Boolean).join(', ');
      const nomUrl = `https://nominatim.openstreetmap.org/search?format=jsonv2&extratags=1&namedetails=1&limit=2&q=${encodeURIComponent(q)}`;
      const res = await fetch(nomUrl, {
        headers: {
          'User-Agent': 'Perkfinity-SEO-Enrichment/1.0 (https://www.perkfinity.net)',
          'Accept': 'application/json'
        },
        signal: AbortSignal.timeout(Math.min(2200, timeoutMs))
      });
      if (res.ok) {
        const rows = await res.json();
        if (Array.isArray(rows) && rows.length > 0) {
          const nameTokens = bName.toLowerCase().split(/[^a-z0-9]+/).filter(t => t.length >= 3);
          const hit = rows.find(r => {
            const disp = String(r.display_name || '').toLowerCase();
            return nameTokens.length > 0 && nameTokens.some(t => disp.includes(t)) && disp.includes(cleanCity.toLowerCase());
          });
          if (hit) {
            const tags = hit.extratags || {};
            const tagSummary = [
              hit.type && hit.type !== 'yes' ? `type: ${hit.type}` : '',
              tags.cuisine ? `cuisine: ${tags.cuisine}` : '',
              tags['healthcare:speciality'] ? `specialty: ${tags['healthcare:speciality']}` : '',
              tags.beauty ? `beauty: ${tags.beauty}` : '',
              tags.service ? `service: ${tags.service}` : '',
              tags.description ? `description: ${tags.description}` : ''
            ].filter(Boolean).join('; ');
            if (tagSummary) facts.push(`OpenStreetMap verified POI tags: ${tagSummary}`);
            const osmSite = normalizeMerchantWebsite(tags.website || tags['contact:website'] || '');
            if (osmSite) discoveredWebsite = osmSite;
          }
        }
      }
    } catch {
      // ignore Nominatim timeout
    }
  }

  // 2. Polite HTTP 200 OpenGraph / meta description check on public profile/order URLs (skips any 401/403/429/blocked site)
  const candidateUrls = [
    normalizePublicProfileUrl(merchant?.order_url),
    normalizePublicProfileUrl(merchant?.review_url),
    normalizePublicProfileUrl(merchant?.website)
  ].filter(Boolean).slice(0, 2);

  for (const pUrl of candidateUrls) {
    try {
      const res = await fetch(pUrl, {
        redirect: 'follow',
        headers: {
          'User-Agent': 'Mozilla/5.0 (compatible; PerkfinityBot/1.0; +https://www.perkfinity.net)',
          'Accept': 'text/html,application/xhtml+xml'
        },
        signal: AbortSignal.timeout(Math.min(2000, timeoutMs))
      });
      if (!res.ok) continue;
      const html = (await res.text()).slice(0, 60000);
      if (BLOCKED_OR_PARKED_RE.test(html.slice(0, 1500))) continue;
      const $ = cheerio.load(html);
      const ogTitle = ($('meta[property="og:title"]').attr('content') || $('title').text() || '').replace(/\s+/g, ' ').trim();
      const ogDesc = ($('meta[property="og:description"]').attr('content') || $('meta[name="description"]').attr('content') || '').replace(/\s+/g, ' ').trim();
      const snippet = [ogTitle, ogDesc].filter(s => s && s.length >= 12 && !BLOCKED_OR_PARKED_RE.test(s)).join(' — ');
      if (snippet.length >= 30) {
        facts.push(`Public listing metadata (${new URL(pUrl).hostname}): ${snippet.slice(0, 420)}`);
      }
    } catch {
      // ignore unreachable profile URL
    }
  }

  return { facts, discoveredWebsite };
}

/**
 * Tier 3 Free-Tier Grounded Extraction: Extracts grounded specialty headline, summary, and search terms
 * strictly from verified merchant bio, specific welcome offer, OpenStreetMap tags, and public profile snippets
 * using standard Gemini Flash-Lite (0 paid tool quota required; never hallucinates unverified services).
 */
async function extractSeoFromVerifiedContext({ merchant, openFacts = [], apiKey, model = DEFAULT_GEMINI_MODEL, timeoutMs = 8000 }) {
  if (!apiKey) return { ok: false, reason: 'missing_api_key' };
  const bName = String(merchant?.business_name || '').trim();
  if (!bName || /\b(dev\s+e2e|regression\s+test|nonexistent-perkfinity)\b/i.test(`${bName} ${merchant?.website || ''}`)) {
    return { ok: false, reason: 'synthetic_test_merchant' };
  }

  const bio = String(merchant?.promo_description || '').replace(/\s+/g, ' ').trim();
  const offer = String(merchant?.welcome_offer_text || '').replace(/\s+/g, ' ').trim();
  const category = String(merchant?.business_category || '').trim();
  const cleanCity = String(merchant?.city || '').split(',')[0].trim();
  const cleanState = String(merchant?.state || '').trim();
  const urlSlugHints = [merchant?.review_url, merchant?.order_url, merchant?.website]
    .filter(Boolean)
    .map(u => String(u).slice(0, 140));

  // Require real substantive signal (either verified open-web/profile facts, a substantive >=40-char bio, or specific item nouns in offer + business name)
  const hasRealBio = bio.length >= 40;
  const hasOpenFacts = Array.isArray(openFacts) && openFacts.length > 0;
  const hasSpecificOfferOrUrl = offer.split(/\s+/).length >= 3 || urlSlugHints.length > 0;
  if (!hasRealBio && !hasOpenFacts && !hasSpecificOfferOrUrl) {
    return { ok: false, reason: 'insufficient_verified_context' };
  }

  const contextBlock = [
    `- Business Name: "${bName}"`,
    category ? `- Broad Directory Bucket (use ONLY the sub-type matching the business name/offer; never assume unrelated words from a combined bucket like "Bakery" on a juice bar): "${category}"` : '',
    cleanCity ? `- Location: ${[cleanCity, cleanState].filter(Boolean).join(', ')}` : '- Presence: Online / Nationwide',
    offer ? `- Verified Member Offer: "${offer}"` : '',
    hasRealBio ? `- Merchant-Provided Business Description: "${bio.slice(0, 900)}"` : '',
    urlSlugHints.length ? `- Official Profile / Ordering Links: ${urlSlugHints.join(' , ')}` : '',
    ...(openFacts || []).map(f => `- ${f}`)
  ].filter(Boolean).join('\n');

  const prompt = [
    `Extract grounded SEO metadata STRICTLY from the verified business profile facts below (do NOT invent unstated specialties, cuisines, or treatments):`,
    contextBlock,
    ``,
    `If the facts above are too vague or generic to determine concrete real-world services/products for "${bName}", set "entity_verified": false and "confidence": "low".`,
    `Otherwise output ONLY a raw JSON object (no markdown fences, no commentary) with these exact keys:`,
    `1. "entity_verified": true | false`,
    `2. "niche_headline": concise 3-7 word classy specialty label grounded strictly in the facts above (e.g., "Fresh Juices, Smoothies & Cafe", "Private Hair Salon & Grooming Studio", "Wildcrafted Sea Moss & Wellness"). Do NOT include the business name, city, prices, or the word "Deals".`,
    `3. "seo_summary": 1-2 natural, inviting factual sentences (max 235 characters total, first sentence <= 105 characters) describing what "${bName}" offers based strictly on the facts above. No cheesy hype and no invented claims.`,
    `4. "services": array of 5-9 concrete search terms grounded strictly in their stated category, offer, bio, and profile facts (combining broad category terms locals search and specific offerings stated above). Do NOT copy raw multi-part Business Category dropdown labels (such as "Bakery & Desserts" or "Home, Auto & Trade") into services.`,
    `5. "confidence": "high" | "medium" | "low".`
  ].join('\n');

  const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent`;
  let res;
  try {
    res = await fetch(endpoint, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-goog-api-key': apiKey
      },
      body: JSON.stringify({
        contents: [{ role: 'user', parts: [{ text: prompt }] }],
        generationConfig: { temperature: 0.1 }
      }),
      signal: AbortSignal.timeout(timeoutMs)
    });
  } catch (err) {
    return { ok: false, reason: 'gemini_ctx_timeout', detail: String(err?.message || err).slice(0, 120) };
  }

  if (!res.ok) {
    const errSnippet = await res.text().catch(() => '');
    return { ok: false, reason: `gemini_ctx_http_${res.status}`, detail: errSnippet.slice(0, 200) };
  }

  const data = await res.json();
  const textOut = (data?.candidates?.[0]?.content?.parts || []).map(p => p.text || '').join('\n').trim();
  const parsed = parseJsonPayload(textOut);
  return validateEnrichmentResult(parsed, merchant);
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
  if (parsed.entity_verified === false) {
    return { ok: false, reason: 'entity_not_verified' };
  }
  const conf = String(parsed.confidence || '').toLowerCase().trim();
  if (conf === 'low') {
    return { ok: false, reason: 'low_confidence' };
  }

  let nicheHeadline = sanitizeOutputText(parsed.niche_headline, 64);
  let seoSummary = sanitizeOutputText(parsed.seo_summary, 260);
  const rawServices = Array.isArray(parsed.services) ? parsed.services : [];

  if (!nicheHeadline || nicheHeadline.length < 6 || BANNED_OUTPUT_RE.test(nicheHeadline)) {
    return { ok: false, reason: 'bad_headline' };
  }
  if (!seoSummary || seoSummary.length < 35 || BANNED_OUTPUT_RE.test(seoSummary)) {
    return { ok: false, reason: 'bad_summary' };
  }

  // Strip city or merchant name if accidentally leaked into headline
  const city = String(merchant.city || '').split(',')[0].trim();
  if (city) {
    const escCity = city.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    nicheHeadline = nicheHeadline.replace(new RegExp(`\\s+(?:in|near|at)\\s+${escCity}\\b.*$`, 'i'), '').trim();
  }
  // Also strip trailing "Deals" / "Coupons" if Gemini appended it
  nicheHeadline = nicheHeadline.replace(/\s+(?:deals|coupons|discounts|offers|specials)\s*$/i, '').trim();

  const seen = new Set();
  const services = [];
  for (const item of rawServices) {
    const cleanKw = sanitizeOutputText(item, 48).replace(/[.,;:|]+$/g, '').trim();
    if (!cleanKw || cleanKw.length < 2) continue;
    if (BANNED_OUTPUT_RE.test(cleanKw)) continue;
    if (RAW_DROPDOWN_CATEGORY_RE.test(cleanKw)) continue;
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
 * Call Gemini Flash-Lite with URL Context (+ optional direct fallback text)
 * to extract grounded service keywords, search headline, and factual summary.
 */
async function extractSeoWithGemini({ merchant, urls, fallbackText = '', apiKey, model = DEFAULT_GEMINI_MODEL, timeoutMs = 12000 }) {
  if (!apiKey) return { ok: false, reason: 'missing_api_key' };
  const targetUrls = (Array.isArray(urls) ? urls : [urls]).filter(Boolean).slice(0, 3);
  if (!targetUrls.length) return { ok: false, reason: 'no_urls' };

  const cleanCity = String(merchant?.city || '').split(',')[0].trim();
  const isOnlineOnly = merchant?.business_presence === 'online' && !cleanCity;
  const locationContext = isOnlineOnly
    ? 'Online / nationwide store'
    : [cleanCity, merchant?.state].filter(Boolean).join(', ') || 'United States';

  const urlListBlock = targetUrls.map(u => `- ${u}`).join('\n');
  const fallbackBlock = (fallbackText && fallbackText.length >= 250)
    ? `\nDirect homepage text snippet (use alongside the live URL(s) above):\n"""\n${fallbackText.slice(0, 3200)}\n"""\n`
    : '';

  const prompt = [
    `Inspect the official business website URL(s) below for "${merchant?.business_name || 'this business'}" (${locationContext}; listed category: "${merchant?.business_category || 'Local Business'}"):`,
    urlListBlock,
    fallbackBlock,
    `Strictly output ONLY a raw JSON object (no markdown fences, no commentary) with these exact keys:`,
    `1. "niche_headline": concise 3-7 word classy specialty label that leads with the core business type or offering most people search (e.g., "Pizza, Halal Sandwiches & Persian Cafe", "Auto Repair, Brakes & Tires", "Med Spa, Botox & Laser Skincare", "Family & Cosmetic Dentistry"). Do NOT include the business name, city, prices, or the word "Deals".`,
    `2. "seo_summary": 1-2 natural, inviting sentences (max 235 characters total, first sentence <= 105 characters) factually describing what they offer or specialize in based on the site (if multi-location, focus on "${locationContext}"). No cheesy hype ("Welcome to", "Premier", "Call today") and no invented discounts.`,
    `3. "services": array of 8-10 concrete grounded search terms from the site combining: (a) 3-4 broad high-volume terms locals search (e.g., "pizza", "pizza restaurant", "brake repair", "haircut") AND (b) 4-6 specific menu items, treatments, or specialties explicitly stated on the site (e.g., "Persian pizza", "halal sandwiches", "synthetic oil change", "Botox & Dysport"). Never invent offerings not present on the site.`,
    `4. "confidence": "high" | "medium" | "low". Set "low" if the website is blocked, parked, under construction, returns an error, or cannot be read.`
  ].join('\n');

  const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent`;
  const hasUsableFallbackText = typeof fallbackText === 'string' && fallbackText.length >= 250;

  let data = null;
  let usedDirectTextFallback = false;
  try {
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
      signal: AbortSignal.timeout(hasUsableFallbackText ? Math.min(timeoutMs, 6500) : timeoutMs)
    });

    if (!res.ok) {
      const errSnippet = await res.text().catch(() => '');
      if (!hasUsableFallbackText) {
        return { ok: false, reason: `gemini_http_${res.status}`, detail: errSnippet.slice(0, 200) };
      }
    } else {
      data = await res.json();
    }
  } catch (err) {
    if (!hasUsableFallbackText) {
      return { ok: false, reason: 'gemini_url_timeout', detail: String(err?.message || err).slice(0, 120) };
    }
  }

  let candidate = data?.candidates?.[0];
  const urlMeta = candidate?.urlContextMetadata?.urlMetadata || [];
  const urlContextSucceeded = Array.isArray(urlMeta) && urlMeta.some(u => u.urlRetrievalStatus === 'URL_RETRIEVAL_STATUS_SUCCESS');

  // Fast 0.8s recovery when urlContext timed out or failed on a slow Wix/Squarespace site whose homepage text we already scraped
  if ((!candidate || !urlContextSucceeded) && hasUsableFallbackText) {
    try {
      const resFast = await fetch(endpoint, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'x-goog-api-key': apiKey
        },
        body: JSON.stringify({
          contents: [{ role: 'user', parts: [{ text: prompt }] }],
          generationConfig: { temperature: 0.1 }
        }),
        signal: AbortSignal.timeout(4500)
      });
      if (resFast.ok) {
        const fastData = await resFast.json();
        if (fastData?.candidates?.[0]) {
          candidate = fastData.candidates[0];
          usedDirectTextFallback = true;
        }
      }
    } catch {
      // fall through
    }
  }

  if (!urlContextSucceeded && !usedDirectTextFallback && !hasUsableFallbackText) {
    return { ok: false, reason: 'site_unreadable' };
  }
  if (!candidate) {
    return { ok: false, reason: 'site_unreadable' };
  }

  const textOut = (candidate?.content?.parts || []).map(p => p.text || '').join('\n').trim();
  const parsed = parseJsonPayload(textOut);
  return validateEnrichmentResult(parsed, merchant);
}

/**
 * Grounded Google Search / Google Maps / Yelp fallback for businesses without an official website,
 * Instagram/Yelp/Maps-only businesses, or Cloudflare-blocked websites.
 * Strictly verifies business identity + city/state before accepting results.
 */
async function extractSeoWithGoogleSearch({ merchant, apiKey, model = DEFAULT_GEMINI_MODEL, timeoutMs = 12000 }) {
  if (!apiKey) return { ok: false, reason: 'missing_api_key' };
  const bName = String(merchant?.business_name || '').trim();
  if (!bName || bName.length < 2) return { ok: false, reason: 'missing_business_name' };

  // Never run external search grounding on synthetic automated test placeholders
  if (/\b(dev\s+e2e|regression\s+test|nonexistent-perkfinity)\b/i.test(`${bName} ${merchant?.website || ''}`)) {
    return { ok: false, reason: 'synthetic_test_merchant' };
  }

  const cleanCity = String(merchant?.city || '').split(',')[0].trim();
  const cleanState = String(merchant?.state || '').trim().toUpperCase();
  const isOnlineOnly = merchant?.business_presence === 'online' && !cleanCity;

  const profileUrls = [
    normalizePublicProfileUrl(merchant?.website),
    normalizePublicProfileUrl(merchant?.review_url),
    normalizePublicProfileUrl(merchant?.order_url)
  ].filter(Boolean);

  // Require either a city/state (for local/hybrid/mobile) OR a public profile/social/review URL (for online-only)
  if (isOnlineOnly && profileUrls.length === 0) {
    return { ok: false, reason: 'insufficient_online_identity' };
  }

  const identityLines = [
    `- Business Name: "${bName}"`,
    merchant?.business_category ? `- Category: "${merchant.business_category}"` : '',
    isOnlineOnly
      ? `- Presence: Online / Nationwide Brand`
      : `- Exact Location: ${[merchant?.address, cleanCity, cleanState, merchant?.postal_code].filter(Boolean).join(', ')}`,
    merchant?.public_phone ? `- Phone: ${merchant.public_phone}` : '',
    profileUrls.length ? `- Known Official / Yelp / Google Maps / Social Links: ${profileUrls.join(' , ')}` : ''
  ].filter(Boolean).join('\n');

  const prompt = [
    `Use Google Search to look up verified public listings (Google Maps, Yelp, official website, or official social/directory pages) for this SPECIFIC business:`,
    identityLines,
    ``,
    `CRITICAL VERIFICATION RULE:`,
    isOnlineOnly
      ? `You MUST confirm the search results match the exact brand "${bName}" at ${profileUrls.join(' or ')}. If no matching public listing exists, set "entity_verified": false and "confidence": "low".`
      : `You MUST confirm the search results match "${bName}" operating in or serving ${cleanCity || 'this area'}${cleanState ? ', ' + cleanState : ''}. Do NOT mix in information from an unrelated business with a similar name in a different state or region. If you cannot verify this specific business on Google/Yelp/Maps, set "entity_verified": false and "confidence": "low".`,
    ``,
    `Strictly output ONLY a raw JSON object (no markdown fences, no commentary) with these exact keys:`,
    `1. "entity_verified": true | false`,
    `2. "matched_state": 2-letter US state code confirmed from listings (e.g. "CA"), or "ONLINE" for online-only brands, or "" if unverified.`,
    `3. "niche_headline": concise 3-7 word classy specialty label based strictly on verified listings/reviews (e.g., "Fresh Juices, Smoothies & Acai Bowls", "Men's & Women's Haircuts & Barbershop", "Auto Repair, Tires & Brake Service"). Do NOT include the business name, city, ratings, prices, or the word "Deals".`,
    `4. "seo_summary": 1-2 natural, factual sentences (max 235 characters total, first sentence <= 105 characters) summarizing their real offerings and customer-loved specialties from verified listings/reviews. No hype, no star-rating numbers, no invented discounts.`,
    `5. "services": array of 6-10 concrete offerings, menu items, treatments, or services confirmed from their Google/Yelp/directory listings (combining 3-4 broad search terms and 3-6 specific specialties). Never invent unverified items.`,
    `6. "confidence": "high" | "medium" | "low".`
  ].join('\n');

  const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent`;
  let res;
  try {
    res = await fetch(endpoint, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-goog-api-key': apiKey
      },
      body: JSON.stringify({
        contents: [{ role: 'user', parts: [{ text: prompt }] }],
        tools: [{ googleSearch: {} }],
        generationConfig: { temperature: 0.1 }
      }),
      signal: AbortSignal.timeout(timeoutMs)
    });
  } catch (err) {
    return { ok: false, reason: 'gemini_search_timeout', detail: String(err?.message || err).slice(0, 120) };
  }

  if (!res.ok) {
    const errSnippet = await res.text().catch(() => '');
    return { ok: false, reason: `gemini_search_http_${res.status}`, detail: errSnippet.slice(0, 200) };
  }

  const data = await res.json();
  const candidate = data?.candidates?.[0];
  const groundingChunks = candidate?.groundingMetadata?.groundingChunks || [];
  if (!Array.isArray(groundingChunks) || groundingChunks.length === 0) {
    return { ok: false, reason: 'ungrounded_search' };
  }

  const textOut = (candidate?.content?.parts || []).map(p => p.text || '').join('\n').trim();
  const parsed = parseJsonPayload(textOut);
  if (!parsed || parsed.entity_verified !== true) {
    return { ok: false, reason: 'entity_not_verified' };
  }

  // State mismatch guard for local businesses
  if (!isOnlineOnly && cleanState && cleanState.length === 2 && parsed.matched_state) {
    const mState = String(parsed.matched_state).trim().toUpperCase();
    if (mState.length === 2 && mState !== cleanState) {
      return { ok: false, reason: `state_mismatch_${mState}_vs_${cleanState}` };
    }
  }

  return validateEnrichmentResult(parsed, merchant);
}

/**
 * End-to-end safe merchant SEO enrichment runner.
 * Never throws upstream — records 'enriched' or 'fallback' in DB cleanly.
 */
async function enrichMerchantSeo(sql, merchantId, opts = {}) {
  if (!sql || !merchantId) return { status: 'skipped', reason: 'missing_args' };
  const timeoutMs = opts.timeoutMs || 10000;
  const force = Boolean(opts.force);

  try {
    const [m] = await sql`
      SELECT m.id, m.business_name, m.business_category, m.business_presence,
             m.website, m.review_url, m.order_url, m.public_phone, m.welcome_offer_text,
             m.promo_description, m.application_status, m.billing_status, m.status, m.is_hidden,
             m.seo_niche_headline, m.seo_summary, m.seo_keywords,
             m.seo_enrichment_status, m.seo_enriched_at, m.seo_source_url,
             l.address, l.city, l.state, l.postal_code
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

    const normalizedUrl = normalizeMerchantWebsite(m.website) || normalizeMerchantWebsite(m.order_url);
    const sourceKey = buildEnrichmentSourceKey(m, normalizedUrl);

    // Cooldown check: skip re-fetching if same source key already enriched within 180 days
    const matchesCooldownSource = m.seo_source_url === sourceKey
      || m.seo_source_url === `context:${sourceKey}`
      || m.seo_source_url === `search:${sourceKey}`;
    if (!force && m.seo_enrichment_status === 'enriched' && matchesCooldownSource && m.seo_enriched_at) {
      const ageMs = Date.now() - new Date(m.seo_enriched_at).getTime();
      if (ageMs < COOLDOWN_MS) {
        return { status: 'cached', sourceUrl: sourceKey };
      }
    }

    const apiKey = opts.apiKey !== undefined ? opts.apiKey : process.env.GEMINI_API_KEY;
    const customExtractor = opts.geminiFn;
    const customSearchExtractor = opts.searchFn;
    if (!customExtractor && !customSearchExtractor && (!apiKey || process.env.NODE_ENV === 'test')) {
      await sql`
        UPDATE "Merchant"
        SET seo_enrichment_status = 'pending',
            seo_source_url = ${sourceKey},
            updated_at = NOW()
        WHERE id = ${merchantId}
      `;
      return { status: 'pending', reason: 'no_api_key_or_test_env' };
    }

    let result = null;
    let finalSourceUrl = sourceKey;
    const activeModel = opts.model || DEFAULT_GEMINI_MODEL;

    // 1. Tier 1: Direct official website (or official order_url domain) scrape + Gemini URL Context
    if (normalizedUrl) {
      const discovery = opts.discoveryFn
        ? await opts.discoveryFn(normalizedUrl)
        : await discoverSubpagesAndText(normalizedUrl, Math.min(3800, Math.floor(timeoutMs * 0.4)));

      // Only invoke Gemini urlContext if the site was reachable OR returned an HTTP block (401/403/429) where Google's crawler may still succeed; skip dead DNS/connection failures immediately
      if (discovery.reachable || discovery.blocked) {
        const targetUrls = [normalizedUrl, ...(discovery.subpages || [])].slice(0, 3);
        const geminiTimeout = discovery.reachable ? Math.max(4000, timeoutMs - 2000) : Math.min(4500, Math.max(3000, timeoutMs - 3000));
        result = customExtractor
          ? await customExtractor({ merchant: m, urls: targetUrls, fallbackText: discovery.fallbackText || '', apiKey })
          : await extractSeoWithGemini({
              merchant: m,
              urls: targetUrls,
              fallbackText: discovery.fallbackText || '',
              apiKey,
              model: activeModel,
              timeoutMs: geminiTimeout
            });
      }
    }

    // 2. Tier 2: Grounded Google Search / Maps / Yelp fallback (active whenever AI Studio key has Search Grounding quota)
    if ((!result || !result.ok) && (!customExtractor || customSearchExtractor)) {
      const searchTimeout = Math.min(5200, Math.max(3500, Math.floor(timeoutMs * 0.52)));
      const searchRes = customSearchExtractor
        ? await customSearchExtractor({ merchant: m, apiKey })
        : await extractSeoWithGoogleSearch({
            merchant: m,
            apiKey,
            model: activeModel,
            timeoutMs: searchTimeout
          });
      if (searchRes && searchRes.ok) {
        result = searchRes;
        finalSourceUrl = normalizedUrl ? `search:${normalizedUrl}` : sourceKey;
      } else if (!result) {
        result = searchRes;
      }
    }

    // 3. Tier 3: Free-Tier OpenStreetMap POI + Public OpenGraph + Verified Merchant Bio/Offer Extraction
    //    (Handles no-website/social-only/SPA stores even when Free-Tier AI Studio key has 0 googleSearch quota!)
    if ((!result || !result.ok) && !customExtractor && !customSearchExtractor) {
      const openCtx = await discoverOpenDataAndProfileContext(m, 3000);
      // If OpenStreetMap revealed an official website that wasn't entered on the profile, try Tier 1 URL Context on it!
      if (openCtx.discoveredWebsite && openCtx.discoveredWebsite !== normalizedUrl) {
        const disc2 = await discoverSubpagesAndText(openCtx.discoveredWebsite, 3000);
        if (!disc2.blocked) {
          const osmWebRes = await extractSeoWithGemini({
            merchant: m,
            urls: [openCtx.discoveredWebsite, ...(disc2.subpages || [])].slice(0, 2),
            fallbackText: disc2.fallbackText || '',
            apiKey,
            model: activeModel,
            timeoutMs: 5500
          });
          if (osmWebRes && osmWebRes.ok) {
            result = osmWebRes;
            finalSourceUrl = openCtx.discoveredWebsite;
          }
        }
      }
      if (!result || !result.ok) {
        const ctxRes = await extractSeoFromVerifiedContext({
          merchant: m,
          openFacts: openCtx.facts,
          apiKey,
          model: activeModel,
          timeoutMs: 5500
        });
        if (ctxRes && ctxRes.ok) {
          result = ctxRes;
          finalSourceUrl = `context:${sourceKey}`;
        } else if (!result) {
          result = ctxRes;
        }
      }
    }

    if (!result || !result.ok) {
      // Keep status = 'pending' ONLY if Gemini itself hit a transient rate/server error so nightly cron retries
      const isTransientGeminiErr = /^gemini_(?:http|ctx_http)_(?:429|5\d\d)$/.test(String(result?.reason || ''));
      const nextStatus = isTransientGeminiErr && (!m.seo_enrichment_status || m.seo_enrichment_status === 'pending')
        ? 'pending'
        : 'fallback';
      await sql`
        UPDATE "Merchant"
        SET seo_enrichment_status = ${nextStatus},
            seo_enriched_at = NOW(),
            seo_source_url = ${finalSourceUrl},
            updated_at = NOW()
        WHERE id = ${merchantId}
      `;
      return { status: nextStatus, reason: result?.reason || 'enrichment_rejected', sourceUrl: finalSourceUrl };
    }

    await sql`
      UPDATE "Merchant"
      SET seo_niche_headline = ${result.niche_headline},
          seo_summary = ${result.seo_summary},
          seo_keywords = ${result.services},
          seo_enrichment_status = 'enriched',
          seo_enriched_at = NOW(),
          seo_source_url = ${finalSourceUrl},
          promo_description = CASE
            WHEN COALESCE(TRIM(promo_description), '') = '' THEN ${result.seo_summary}
            ELSE promo_description
          END,
          updated_at = NOW()
      WHERE id = ${merchantId}
    `;

    return {
      status: 'enriched',
      sourceUrl: finalSourceUrl,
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
  normalizePublicProfileUrl,
  buildEnrichmentSourceKey,
  discoverSubpagesAndText,
  parseJsonPayload,
  validateEnrichmentResult,
  extractSeoWithGemini,
  extractSeoWithGoogleSearch,
  discoverOpenDataAndProfileContext,
  extractSeoFromVerifiedContext,
  enrichMerchantSeo
};
