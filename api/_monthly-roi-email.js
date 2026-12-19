/**
 * Perkfinity — Monthly ROI Digest Email & Pacific Time Analytics Helpers
 *
 * Prefixed with `_` so Vercel counts 0 additional serverless functions (Hobby 12-cap).
 * Reused by:
 *   - GET /api/v1/cron/send-monthly-roi-emails
 *   - GET /api/v1/analytics/merchant-roi
 *   - POST /api/v1/analytics/merchant-roi/send-email
 *   - GET /api/v1/admin/analytics/outbound-summary
 */

'use strict';

const TIMEZONE = 'America/Los_Angeles';

/**
 * Converts a YYYY-MM-DD Pacific Time calendar date into the exact UTC Date
 * representing 00:00:00.000 America/Los_Angeles (handling PST -08:00 & PDT -07:00).
 */
function ptMidnightToUtc(yr, mo, dy) {
  const probe = new Date(Date.UTC(yr, mo - 1, dy, 8, 0, 0));
  const offsetStr =
    new Intl.DateTimeFormat('en-US', {
      timeZone: TIMEZONE,
      timeZoneName: 'shortOffset',
    })
      .formatToParts(probe)
      .find((p) => p.type === 'timeZoneName')?.value || 'GMT-8';
  const match = offsetStr.match(/GMT([+-]?\d+)/);
  const offsetHours = match ? Number(match[1]) : -8;
  return new Date(Date.UTC(yr, mo - 1, dy, -offsetHours, 0, 0, 0));
}

/**
 * Parses YYYY-MM-DD strings as America/Los_Angeles calendar bounds:
 *   start -> 00:00:00.000 PT (or 2020-01-01T00:00:00.000Z when omitted)
 *   end   -> 23:59:59.999 PT (or now when omitted)
 */
function parsePTDateBounds(startDateStr, endDateStr, defaultStartStr = '2020-01-01T00:00:00.000Z') {
  const parseYmd = (raw) => {
    const m = String(raw || '').trim().match(/^(\d{4})-(\d{2})-(\d{2})$/);
    if (!m) return null;
    return { yr: Number(m[1]), mo: Number(m[2]), dy: Number(m[3]) };
  };

  let start;
  const sParts = parseYmd(startDateStr);
  if (sParts) {
    start = ptMidnightToUtc(sParts.yr, sParts.mo, sParts.dy);
  } else if (startDateStr) {
    const parsed = new Date(startDateStr);
    start = Number.isNaN(parsed.getTime()) ? new Date(defaultStartStr) : parsed;
  } else {
    start = new Date(defaultStartStr);
  }

  let end;
  const eParts = parseYmd(endDateStr);
  if (eParts) {
    const nextDay = new Date(Date.UTC(eParts.yr, eParts.mo - 1, eParts.dy + 1, 12, 0, 0));
    const endExclusive = ptMidnightToUtc(
      nextDay.getUTCFullYear(),
      nextDay.getUTCMonth() + 1,
      nextDay.getUTCDate()
    );
    end = new Date(endExclusive.getTime() - 1);
  } else if (endDateStr) {
    const parsed = new Date(endDateStr);
    end = Number.isNaN(parsed.getTime()) ? new Date() : parsed;
  } else {
    end = new Date();
  }

  return { start, end };
}

/**
 * Returns UTC bounds [startUtc, endUtc] and readable label for the previous calendar month in PT.
 */
function getPreviousMonthPTBounds(now = new Date()) {
  const ptParts = new Intl.DateTimeFormat('en-US', {
    timeZone: TIMEZONE,
    year: 'numeric',
    month: 'numeric',
  }).formatToParts(now);

  const curYear = Number(ptParts.find((p) => p.type === 'year').value);
  const curMonth = Number(ptParts.find((p) => p.type === 'month').value);

  const targetYear = curMonth === 1 ? curYear - 1 : curYear;
  const targetMonth = curMonth === 1 ? 12 : curMonth - 1;
  const periodKey = `${targetYear}-${String(targetMonth).padStart(2, '0')}`;

  const nextYear = targetMonth === 12 ? targetYear + 1 : targetYear;
  const nextMonth = targetMonth === 12 ? 1 : targetMonth + 1;

  const startUtc = ptMidnightToUtc(targetYear, targetMonth, 1);
  const endExclusiveUtc = ptMidnightToUtc(nextYear, nextMonth, 1);
  const endUtc = new Date(endExclusiveUtc.getTime() - 1);

  const monthLabel = new Intl.DateTimeFormat('en-US', {
    timeZone: TIMEZONE,
    month: 'long',
    year: 'numeric',
  }).format(new Date(Date.UTC(targetYear, targetMonth - 1, 15, 12, 0, 0)));

  return { periodKey, monthLabel, startUtc, endUtc };
}

function escapeHtml(str) {
  return String(str ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

/**
 * Computes guarded first-joined Gateway Network Cross-Traffic for a merchant in [startUtc, endUtc].
 * Populates `top_sources` ONLY when `includeSources === true` (Admin views); merchants/emails get `[]`.
 */
async function computeMerchantNetworkCrossTraffic(sql, targetMerchantId, startUtc, endUtc, includeSources = false) {
  const result = {
    external_members: 0,
    origin_store_count: 0,
    external_redemptions: 0,
    eligible_to_display: false,
    min_threshold: 3,
    top_sources: [],
  };

  try {
    const extRows = await sql`
      WITH first_joins AS (
        SELECT DISTINCT ON (mm.user_id)
          mm.user_id,
          mm.merchant_id AS origin_merchant_id,
          m.business_name AS origin_business_name
        FROM "MerchantMember" mm
        JOIN "Merchant" m ON m.id = mm.merchant_id
        WHERE COALESCE(m.business_name, '') <> '[Deleted]'
          AND COALESCE(m.billing_status, '') <> 'deleted'
          AND COALESCE(m.account_blocked, false) = false
          AND COALESCE(m.is_hidden, false) = false
        ORDER BY mm.user_id ASC, mm.created_at ASC NULLS LAST, mm.id ASC
      ),
      ext_members AS (
        SELECT fj.user_id, fj.origin_merchant_id, fj.origin_business_name
        FROM "MerchantMember" mm
        JOIN first_joins fj ON fj.user_id = mm.user_id
        WHERE mm.merchant_id = ${targetMerchantId}
          AND fj.origin_merchant_id <> ${targetMerchantId}
          AND mm.created_at >= ${startUtc}
          AND mm.created_at <= ${endUtc}
      )
      SELECT origin_merchant_id, origin_business_name, COUNT(DISTINCT user_id)::int AS cnt
      FROM ext_members
      GROUP BY origin_merchant_id, origin_business_name
      ORDER BY cnt DESC, origin_business_name ASC
    `;

    const [extRedRow] = await sql`
      WITH first_joins AS (
        SELECT DISTINCT ON (mm.user_id)
          mm.user_id,
          mm.merchant_id AS origin_merchant_id
        FROM "MerchantMember" mm
        JOIN "Merchant" m ON m.id = mm.merchant_id
        WHERE COALESCE(m.business_name, '') <> '[Deleted]'
          AND COALESCE(m.billing_status, '') <> 'deleted'
          AND COALESCE(m.account_blocked, false) = false
          AND COALESCE(m.is_hidden, false) = false
        ORDER BY mm.user_id ASC, mm.created_at ASC NULLS LAST, mm.id ASC
      )
      SELECT COUNT(*)::int AS cnt
      FROM "Redemption" r
      JOIN "Campaign" c ON c.id = r.campaign_id
      JOIN first_joins fj ON fj.user_id = r.user_id
      WHERE c.merchant_id = ${targetMerchantId}
        AND fj.origin_merchant_id <> ${targetMerchantId}
        AND (r.status = 'redeemed' OR r.redeemed = true)
        AND COALESCE(r.redeemed_at, r.claimed_at, r.issued_at) >= ${startUtc}
        AND COALESCE(r.redeemed_at, r.claimed_at, r.issued_at) <= ${endUtc}
    `;

    const totalExt = extRows.reduce((s, r) => s + (Number(r.cnt) || 0), 0);
    result.external_members = totalExt;
    result.origin_store_count = extRows.length;
    result.external_redemptions = Number(extRedRow?.cnt) || 0;
    result.eligible_to_display = totalExt >= 3;
    result.top_sources = includeSources
      ? extRows.slice(0, 4).map((r) => ({
          merchant_id: r.origin_merchant_id,
          name: r.origin_business_name || 'Local Store',
          count: Number(r.cnt) || 0,
        }))
      : [];
  } catch (e) {
    console.warn('[computeMerchantNetworkCrossTraffic] warning:', e?.message || e);
  }

  return result;
}

/**
 * Renders the guarded (>= 3 external shoppers) cross-traffic email callout.
 * Never reveals competing store names and never prints "0 redemptions".
 */
function buildNetworkCrossTrafficEmailBlock(netCross) {
  if (!netCross || !netCross.eligible_to_display || Number(netCross.external_members || 0) < 3) {
    return '';
  }

  const extM = Number(netCross.external_members || 0);
  const origC = Number(netCross.origin_store_count || 0);
  const extR = Number(netCross.external_redemptions || 0);

  const copy =
    extR > 0
      ? `The Perkfinity local network brought you <strong style="color:#15803d;">${extM.toLocaleString()} brand-new shopper${extM === 1 ? '' : 's'}</strong> from <strong style="color:#15803d;">${origC} neighboring local business${origC === 1 ? '' : 'es'}</strong> — driving <strong style="color:#15803d;">${extR.toLocaleString()} verified in-store redemption${extR === 1 ? '' : 's'}</strong>!`
      : `The Perkfinity local network brought you <strong style="color:#15803d;">${extM.toLocaleString()} brand-new shopper${extM === 1 ? '' : 's'}</strong> who originally discovered Perkfinity at <strong style="color:#15803d;">${origC} neighboring local business${origC === 1 ? '' : 'es'}</strong> — keeping neighborhood discovery flowing straight to your door!`;

  return `
    <div style="margin:0 0 22px; background:#f0fdf4; border:1.5px solid #86efac; border-radius:12px; padding:16px 18px;">
      <div style="font-size:12px; font-weight:800; color:#15803d; text-transform:uppercase; letter-spacing:0.6px; margin-bottom:6px;">
        &#x1F578;&#xFE0F; Local Network Cross-Traffic Momentum
      </div>
      <div style="font-size:13.5px; color:#0f172a; line-height:1.55;">
        ${copy}
      </div>
    </div>`;
}

function buildMonthlyRoiEmailHtml({ businessName, monthLabel, stats, netCross }) {
  const reach = Number(stats.views || 0) + Number(stats.actions || 0);
  const crossTrafficBlock = buildNetworkCrossTrafficEmailBlock(netCross);

  return `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>${escapeHtml(businessName)} — ${escapeHtml(monthLabel)} Perkfinity ROI Report</title>
</head>
<body style="margin:0; padding:0; background:#f8fafc; font-family:-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Arial, sans-serif; color:#0f172a;">
  <div style="padding:28px 16px;">
    <div style="max-width:600px; margin:0 auto; background:#ffffff; border:1px solid #e2e8f0; border-radius:16px; overflow:hidden;">
      <div style="background:linear-gradient(135deg,#5B3FA5 0%,#7C5CC2 100%); padding:24px 28px; color:#ffffff;">
        <div style="font-size:12px; font-weight:700; letter-spacing:0.08em; text-transform:uppercase; opacity:0.88;">Perkfinity Monthly Performance Report</div>
        <h1 style="margin:6px 0 2px; font-size:22px; font-weight:800; color:#ffffff;">${escapeHtml(businessName)}</h1>
        <div style="font-size:14px; opacity:0.92;">Results for <strong>${escapeHtml(monthLabel)}</strong></div>
      </div>

      <div style="padding:24px 28px;">
        <table width="100%" cellpadding="0" cellspacing="0" style="border-collapse:separate; border-spacing:10px; margin:-10px -10px 14px;">
          <tr>
            <td style="width:50%; background:#f5f3ff; border:1px solid #ddd6fe; border-radius:12px; padding:16px; text-align:center;">
              <div style="font-size:26px; font-weight:800; color:#5B3FA5;">${reach.toLocaleString()}</div>
              <div style="font-size:12px; color:#475569; font-weight:600; margin-top:4px;">Total Customer Reach</div>
            </td>
            <td style="width:50%; background:#ecfdf5; border:1px solid #a7f3d0; border-radius:12px; padding:16px; text-align:center;">
              <div style="font-size:26px; font-weight:800; color:#047857;">${Number(stats.actions || 0).toLocaleString()}</div>
              <div style="font-size:12px; color:#475569; font-weight:600; margin-top:4px;">Direct Customer Actions</div>
            </td>
          </tr>
          <tr>
            <td style="width:50%; background:#f8fafc; border:1px solid #e2e8f0; border-radius:12px; padding:16px; text-align:center;">
              <div style="font-size:24px; font-weight:800; color:#0f172a;">${Number(stats.newMembers || 0).toLocaleString()}</div>
              <div style="font-size:12px; color:#475569; font-weight:600; margin-top:4px;">New Members Joined</div>
            </td>
            <td style="width:50%; background:#f8fafc; border:1px solid #e2e8f0; border-radius:12px; padding:16px; text-align:center;">
              <div style="font-size:24px; font-weight:800; color:#0f172a;">${Number(stats.redemptions || 0).toLocaleString()}</div>
              <div style="font-size:12px; color:#475569; font-weight:600; margin-top:4px;">In-Store Perks Redeemed</div>
            </td>
          </tr>
        </table>

        ${crossTrafficBlock}

        <div style="margin:0 0 20px; padding:14px 16px; background:#f8fafc; border-radius:10px; border:1px solid #e2e8f0; font-size:13px; color:#334155; line-height:1.65;">
          <strong>Channel &amp; Action Highlights:</strong><br/>
          &bull; Perkfinity Mobile App Actions: <strong>${Number(stats.appActions || 0).toLocaleString()}</strong> &nbsp;|&nbsp;
          Web &amp; Local SEO Actions: <strong>${Number(stats.webActions || 0).toLocaleString()}</strong><br/>
          &bull; Store SEO Pages: <strong>${Number(stats.storeSeoPages || 0).toLocaleString()}</strong> &nbsp;|&nbsp;
          City Deal Hubs: <strong>${Number(stats.cityDealHubs || 0).toLocaleString()}</strong><br/>
          &bull; Website / Booking Clicks: <strong>${(Number(stats.websiteClicks || 0) + Number(stats.orderClicks || 0)).toLocaleString()}</strong> &nbsp;|&nbsp;
          Map Directions &amp; Calls: <strong>${(Number(stats.mapClicks || 0) + Number(stats.phoneClicks || 0)).toLocaleString()}</strong>${(Number(stats.friendShares || 0) > 0 || Number(stats.friendLinkOpens || 0) > 0) ? `<br/>&bull; Word-of-Mouth Offer Shares: <strong>${Number(stats.friendShares || 0).toLocaleString()}</strong> &nbsp;|&nbsp; Friend Link Opens: <strong>${Number(stats.friendLinkOpens || 0).toLocaleString()}</strong>` : ''}
        </div>

        <div style="text-align:center; margin-top:22px;">
          <a href="https://www.perkfinity.net/dashboard?tab=traffic"
             style="display:inline-block; background:#5B3FA5; color:#ffffff; text-decoration:none; font-weight:700; font-size:14px; padding:12px 26px; border-radius:10px;">
            View Full Live ROI Dashboard &rarr;
          </a>
        </div>
      </div>

      <div style="padding:14px 28px 20px; border-top:1px solid #e2e8f0; font-size:11px; color:#64748b; text-align:center;">
        You are receiving this automated monthly digest because Monthly ROI Emails are enabled in your Perkfinity Merchant Dashboard.
        Manage preferences anytime inside <a href="https://www.perkfinity.net/dashboard?tab=traffic" style="color:#5B3FA5;">Dashboard &rarr; Traffic &amp; ROI</a>.
      </div>
    </div>
  </div>
</body>
</html>`;
}

/**
 * Runs the automated monthly ROI email digest for the previous Pacific Time calendar month.
 */
async function runMonthlyRoiDigest(sql, { SibApiV3Sdk, dryRun = false, now = new Date() } = {}) {
  const { periodKey, monthLabel, startUtc, endUtc } = getPreviousMonthPTBounds(now);

  const [toggleRow] = await sql`
    SELECT value FROM "SystemSetting"
    WHERE key = 'roi_monthly_emails_enabled'
    LIMIT 1
  `;
  const masterEnabled = toggleRow?.value === 'true';
  if (!masterEnabled) {
    return {
      periodKey,
      monthLabel,
      startUtc: startUtc.toISOString(),
      endUtc: endUtc.toISOString(),
      dryRun,
      masterEnabled: false,
      skippedMasterSwitchOff: true,
      eligible: 0,
      sent: 0,
      skippedAlreadySent: 0,
      skippedNoEmail: 0,
      errors: 0,
      previews: [],
      message: 'Monthly ROI emails are currently disabled in Admin Rollout Controls.',
    };
  }

  const eligibleMerchants = await sql`
    SELECT
      m.id,
      m.business_name,
      m.public_email,
      m.subscription_tier,
      (
        SELECT mu.email
        FROM "MerchantUser" mu
        WHERE mu.merchant_id = m.id
          AND mu.status = 'active'
        ORDER BY mu.created_at ASC
        LIMIT 1
      ) AS owner_email
    FROM "Merchant" m
    WHERE m.monthly_roi_email_enabled = true
      AND COALESCE(m.billing_status, '') NOT IN ('deleted', 'cancelled')
      AND COALESCE(m.account_blocked, false) = false
      AND COALESCE(m.business_name, '') <> '[Deleted]'
      AND LOWER(COALESCE(m.subscription_tier, '')) IN (
        'growth', 'scale', 'online_growth', 'online_scale', 'hybrid_growth', 'hybrid_scale', 'enterprise', 'premium'
      )
    ORDER BY m.business_name ASC
  `;

  let emailApi = null;
  if (!dryRun) {
    if (!process.env.BREVO_API_KEY) throw new Error('BREVO_API_KEY not configured');
    const brevoClient = SibApiV3Sdk.ApiClient.instance;
    brevoClient.authentications['api-key'].apiKey = process.env.BREVO_API_KEY;
    emailApi = new SibApiV3Sdk.TransactionalEmailsApi();
  }

  const results = {
    periodKey,
    monthLabel,
    startUtc: startUtc.toISOString(),
    endUtc: endUtc.toISOString(),
    dryRun,
    masterEnabled: true,
    skippedMasterSwitchOff: false,
    eligible: eligibleMerchants.length,
    sent: 0,
    skippedAlreadySent: 0,
    skippedNoEmail: 0,
    errors: 0,
    previews: [],
  };

  for (const m of eligibleMerchants) {
    const recipient = String(m.owner_email || m.public_email || '').trim().toLowerCase();
    if (!recipient || !recipient.includes('@')) {
      results.skippedNoEmail++;
      continue;
    }

    const [already] = await sql`
      SELECT id FROM "AuditLog"
      WHERE merchant_id = ${m.id}
        AND action = 'monthly_roi_email_sent'
        AND metadata->>'period_key' = ${periodKey}
      LIMIT 1
    `;
    if (already) {
      results.skippedAlreadySent++;
      continue;
    }

    const [clickRow] = await sql`
      SELECT
        COUNT(CASE WHEN action_type IN ('view', 'storefront_view') THEN 1 END)::int AS views,
        COUNT(CASE WHEN action_type NOT IN ('view', 'storefront_view', 'friend_link_open') THEN 1 END)::int AS actions,
        COUNT(CASE WHEN platform IN ('ios', 'android', 'app') AND action_type NOT IN ('view', 'storefront_view', 'friend_link_open') THEN 1 END)::int AS app_actions,
        COUNT(CASE WHEN platform = 'web' AND action_type NOT IN ('view', 'storefront_view', 'friend_link_open') THEN 1 END)::int AS web_actions,
        COUNT(CASE WHEN platform = 'web' AND source IN ('web_store_page', 'web_store_page_vip') AND action_type != 'friend_link_open' THEN 1 END)::int AS store_seo_pages,
        COUNT(CASE WHEN platform = 'web' AND source LIKE 'web_deals_city%' AND action_type != 'friend_link_open' THEN 1 END)::int AS city_deal_hubs,
        COUNT(CASE WHEN action_type = 'website' THEN 1 END)::int AS website_clicks,
        COUNT(CASE WHEN action_type = 'order' THEN 1 END)::int AS order_clicks,
        COUNT(CASE WHEN action_type IN ('map_directions', 'map') THEN 1 END)::int AS map_clicks,
        COUNT(CASE WHEN action_type = 'phone' THEN 1 END)::int AS phone_clicks,
        COUNT(CASE WHEN action_type = 'friend_share' THEN 1 END)::int AS friend_shares,
        COUNT(CASE WHEN action_type = 'friend_link_open' THEN 1 END)::int AS friend_link_opens
      FROM "MerchantOutboundClick"
      WHERE merchant_id = ${m.id}
        AND created_at >= ${startUtc}
        AND created_at <= ${endUtc}
    `;

    const [memberRow] = await sql`
      SELECT COUNT(*)::int AS cnt FROM "MerchantMember"
      WHERE merchant_id = ${m.id}
        AND created_at >= ${startUtc}
        AND created_at <= ${endUtc}
    `;

    const [redemptionRow] = await sql`
      SELECT COUNT(*)::int AS cnt
      FROM "Redemption" r
      JOIN "Campaign" c ON c.id = r.campaign_id
      WHERE c.merchant_id = ${m.id}
        AND (r.status = 'redeemed' OR r.redeemed = true)
        AND COALESCE(r.redeemed_at, r.claimed_at, r.issued_at) >= ${startUtc}
        AND COALESCE(r.redeemed_at, r.claimed_at, r.issued_at) <= ${endUtc}
    `;

    const netCross = await computeMerchantNetworkCrossTraffic(sql, m.id, startUtc, endUtc, false);

    const stats = {
      views: clickRow?.views || 0,
      actions: clickRow?.actions || 0,
      appActions: clickRow?.app_actions || 0,
      webActions: clickRow?.web_actions || 0,
      storeSeoPages: clickRow?.store_seo_pages || 0,
      cityDealHubs: clickRow?.city_deal_hubs || 0,
      websiteClicks: clickRow?.website_clicks || 0,
      orderClicks: clickRow?.order_clicks || 0,
      mapClicks: clickRow?.map_clicks || 0,
      phoneClicks: clickRow?.phone_clicks || 0,
      friendShares: clickRow?.friend_shares || 0,
      friendLinkOpens: clickRow?.friend_link_opens || 0,
      newMembers: memberRow?.cnt || 0,
      redemptions: redemptionRow?.cnt || 0,
    };

    if (dryRun) {
      results.sent++;
      results.previews.push({
        merchantId: m.id,
        businessName: m.business_name,
        recipient,
        reach: stats.views + stats.actions,
        actions: stats.actions,
        newMembers: stats.newMembers,
        redemptions: stats.redemptions,
        networkCrossEligible: netCross.eligible_to_display,
        externalMembers: netCross.external_members,
      });
      continue;
    }

    try {
      const emailObj = new SibApiV3Sdk.SendSmtpEmail();
      emailObj.sender = { name: 'Perkfinity Reports', email: 'reports@perkfinity.net' };
      emailObj.to = [{ email: recipient, name: m.business_name }];
      emailObj.subject = `${m.business_name} — Your ${monthLabel} Perkfinity ROI Report`;
      emailObj.htmlContent = buildMonthlyRoiEmailHtml({
        businessName: m.business_name,
        monthLabel,
        stats,
        netCross,
      });
      await emailApi.sendTransacEmail(emailObj);

      await sql`
        INSERT INTO "AuditLog" (id, actor_type, merchant_id, action, target_type, target_id, metadata)
        VALUES (
          gen_random_uuid()::text,
          'cron',
          ${m.id},
          'monthly_roi_email_sent',
          'Merchant',
          ${m.id},
          ${JSON.stringify({ period_key: periodKey, recipient, stats, network_cross_traffic: netCross })}::jsonb
        )
      `;
      results.sent++;
    } catch (err) {
      results.errors++;
      console.error(`[Cron:MonthlyROI] Failed for merchant ${m.id}:`, err?.message || err);
    }
  }

  return results;
}

module.exports = {
  ptMidnightToUtc,
  parsePTDateBounds,
  getPreviousMonthPTBounds,
  computeMerchantNetworkCrossTraffic,
  buildNetworkCrossTrafficEmailBlock,
  buildMonthlyRoiEmailHtml,
  runMonthlyRoiDigest,
};
