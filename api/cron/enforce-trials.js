/**
 * Perkfinity Trial Expiration & 5-Day Warning Enforcement Cron
 * Runs nightly at 9:02 AM UTC (co-located with enforce-cancellations at 9:00 AM UTC to share warm Neon compute) via Vercel Cron.
 *
 * Two-Stage Engine:
 *  Stage 1 (Amber — 5 Days Left): trial_ends_at <= NOW() + 5 days AND trial_warning_sent_at IS NULL
 *    -> Marks trial_warning_sent_at = NOW(), emails Merchant + Assigned Rep.
 *  Stage 2 (Red — Trial Days Expired): trial_ends_at <= NOW() AND trial_paused_reason IS NULL
 *    - Promo Signup (Card on File): creates Stripe subscription immediately & restores full tier limit.
 *      If card declines -> blocks account, sets is_hidden = true, expires active campaigns, pings IndexNow, alerts Merchant + Rep + Admin.
 *    - Pre-Setup / No Card on File: sets is_hidden = true, trial_paused_reason = 'trial_days_expired', pings IndexNow, alerts Merchant + Rep + Admin.
 */

const { neon } = require('@neondatabase/serverless');
const Stripe = require('stripe');
const SibApiV3Sdk = require('sib-api-v3-sdk');
const {
  isPresetupMerchant,
  getTierMemberCap,
  getMerchantAndRepRecipients,
  sendTrialAlertEmail
} = require('../_trial-helpers');

function resolveStripePriceId(tier, billingCycle) {
  const isAnnual = billingCycle === 'annual';
  const monthly = {
    tier1: process.env.STRIPE_TIER1_PRICE_ID,
    online_starter: process.env.STRIPE_ONLINE_STARTER_PRICE_ID,
    online_growth: process.env.STRIPE_ONLINE_GROWTH_PRICE_ID,
    online_scale: process.env.STRIPE_ONLINE_SCALE_PRICE_ID
  };
  const annual = {
    tier1: process.env.STRIPE_TIER1_ANNUAL_PRICE_ID,
    online_starter: process.env.STRIPE_ONLINE_STARTER_ANNUAL_PRICE_ID,
    online_growth: process.env.STRIPE_ONLINE_GROWTH_ANNUAL_PRICE_ID,
    online_scale: process.env.STRIPE_ONLINE_SCALE_ANNUAL_PRICE_ID
  };
  return (isAnnual ? annual[tier] : monthly[tier]) || null;
}

async function pingIndexNowRemove(businessName, businessPresence, city) {
  if (!businessName || process.env.NODE_ENV === 'test' || process.env.DISABLE_INDEXNOW === 'true') return;
  if (!process.env.VERCEL && process.env.NODE_ENV !== 'production') return;
  try {
    const slug = String(businessName).toLowerCase().trim().replace(/['’]/g, '').replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
    if (!slug) return;
    const urls = [`https://www.perkfinity.net/store/${slug}`];
    if (businessPresence !== 'online') {
      urls.push('https://www.perkfinity.net/localperks', 'https://www.perkfinity.net/deals/orange-county');
      const citySlug = String(city || '').toLowerCase().trim().replace(/['’]/g, '').replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
      if (citySlug) {
        urls.push(`https://www.perkfinity.net/deals/${citySlug}`, `https://www.perkfinity.net/merchants/${citySlug}`);
      }
    } else {
      urls.push('https://www.perkfinity.net/codes');
    }
    const key = '4f8b2e9c7a1d6035b8e4c2a9f1d7063e';
    await fetch('https://api.indexnow.org/indexnow', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json; charset=utf-8' },
      body: JSON.stringify({ host: 'www.perkfinity.net', key, keyLocation: `https://www.perkfinity.net/${key}.txt`, urlList: [...new Set(urls)] }),
      signal: AbortSignal.timeout(1500)
    });
  } catch (err) {
    console.warn('[EnforceTrials] IndexNow warning:', err?.message || err);
  }
}

async function runTrialEnforcement(sql, opts = {}) {
  const stripeClient = opts.stripeClient !== undefined
    ? opts.stripeClient
    : (process.env.STRIPE_SECRET_KEY ? Stripe(process.env.STRIPE_SECRET_KEY) : null);

  // ── STAGE 1: 5-Day Amber Warning (unpaid trials within 5 days of ending) ──
  const soonMerchants = await sql`
    SELECT id, business_name, trial_days, trial_ends_at, billing_starts_at_member_count,
           member_limit, subscription_tier, is_presetup
    FROM "Merchant"
    WHERE trial_ends_at IS NOT NULL
      AND trial_ends_at > NOW()
      AND trial_ends_at <= NOW() + INTERVAL '5 days'
      AND trial_warning_sent_at IS NULL
      AND trial_paused_reason IS NULL
      AND account_blocked = false
      AND stripe_subscription_id IS NULL
      AND COALESCE(billing_status, '') NOT IN ('cancelled', 'deleted', 'payment_failed')
      AND (application_status IS NULL OR application_status = 'approved')
      AND subscription_tier NOT IN ('free_for_life')
      AND business_name != '[Deleted]'
  `;

  let warningsSent = 0;
  for (const m of soonMerchants) {
    await sql`UPDATE "Merchant" SET trial_warning_sent_at = NOW(), updated_at = NOW() WHERE id = ${m.id}`;
    const recipients = await getMerchantAndRepRecipients(sql, m.id);
    const endDateLabel = new Date(m.trial_ends_at).toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric' });
    const subject = `⏳ Heads Up: Your Perkfinity free trial for ${m.business_name} ends on ${endDateLabel}`;
    const html = `
      <div style="font-family:'Helvetica Neue',Arial,sans-serif;max-width:520px;margin:0 auto;border:1px solid #eee;border-radius:14px;overflow:hidden;">
        <div style="background:linear-gradient(135deg,#5b3fa5,#7c5cbf);padding:24px;text-align:center;color:#fff;font-size:22px;font-weight:800;">Perkfinity</div>
        <div style="padding:24px;color:#1f2937;">
          <h2 style="margin:0 0 12px;color:#b45309;font-size:18px;">⏳ Your Free Trial Ends Soon</h2>
          <p style="font-size:14px;line-height:1.6;">Hi <strong>${m.business_name}</strong>,</p>
          <p style="font-size:14px;line-height:1.6;">Your Perkfinity free trial window is scheduled to end on <strong>${endDateLabel}</strong>.</p>
          <p style="font-size:14px;line-height:1.6;">${isPresetupMerchant(m)
            ? 'Upgrade inside your dashboard before the trial ends so your public SEO page, map pin, and new QR member sign-ups stay uninterrupted.'
            : 'If you have a card on file, your selected subscription plan will begin automatically on expiration unless you upgrade or adjust billing beforehand.'}</p>
          <div style="text-align:center;margin:22px 0;">
            <a href="https://www.perkfinity.net/dashboard.html" style="display:inline-block;background:#5b3fa5;color:#fff;font-weight:700;text-decoration:none;padding:12px 24px;border-radius:10px;">Open Merchant Dashboard →</a>
          </div>
        </div>
      </div>`;
    if (recipients.merchantEmail) await sendTrialAlertEmail({ SibApiV3Sdk, to: recipients.merchantEmail, subject, html });
    if (recipients.repEmail) {
      await sendTrialAlertEmail({
        SibApiV3Sdk,
        to: recipients.repEmail,
        subject: `[Rep Follow-Up] ${m.business_name} trial ends ${endDateLabel}`,
        html: `<p>Hi ${recipients.repName || 'Partner'},</p><p><strong>${m.business_name}</strong> has reached the 5-day trial warning window (ends <strong>${endDateLabel}</strong>). Check your <a href="https://www.perkfinity.net/reps/">Rep Dashboard</a> to follow up and help close their upgrade.</p>`
      });
    }
    warningsSent++;
  }

  // ── STAGE 2: Expired Trial Enforcement (trial_ends_at <= NOW()) ──
  const expiredMerchants = await sql`
    SELECT m.id, m.business_name, m.business_presence, m.subscription_tier, m.billing_cycle,
           m.stripe_customer_id, m.stripe_payment_method_id, m.trial_days, m.trial_ends_at,
           m.is_presetup, ml.city
    FROM "Merchant" m
    LEFT JOIN "MerchantLocation" ml ON ml.merchant_id = m.id AND ml.is_active = true
    WHERE m.trial_ends_at IS NOT NULL
      AND m.trial_ends_at <= NOW()
      AND m.trial_paused_reason IS NULL
      AND m.account_blocked = false
      AND m.stripe_subscription_id IS NULL
      AND COALESCE(m.billing_status, '') NOT IN ('cancelled', 'deleted', 'payment_failed')
      AND (m.application_status IS NULL OR m.application_status = 'approved')
      AND m.subscription_tier NOT IN ('free_for_life')
      AND m.business_name != '[Deleted]'
  `;

  let convertedToPaid = 0;
  let pausedNoCard = 0;
  let paymentFailedCount = 0;

  for (const m of expiredMerchants) {
    const recipients = await getMerchantAndRepRecipients(sql, m.id);
    const hasCardOnFile = Boolean(!isPresetupMerchant(m) && m.stripe_customer_id && m.stripe_payment_method_id && stripeClient);
    const priceId = resolveStripePriceId(m.subscription_tier, m.billing_cycle || 'monthly');

    if (hasCardOnFile && priceId) {
      try {
        const sub = await stripeClient.subscriptions.create({
          customer: m.stripe_customer_id,
          items: [{ price: priceId }],
          default_payment_method: m.stripe_payment_method_id,
          metadata: { merchant_id: m.id, trigger: 'trial_days_expired' }
        });
        const nextCap = getTierMemberCap(m.subscription_tier);
        const periodEnd = sub.current_period_end ? new Date(sub.current_period_end * 1000) : null;
        await sql`
          UPDATE "Merchant"
          SET billing_starts_at_member_count = NULL,
              trial_days = NULL,
              trial_ends_at = NULL,
              trial_warning_sent_at = NULL,
              trial_paused_reason = NULL,
              member_limit = ${nextCap},
              member_cap_notified = false,
              stripe_subscription_id = ${sub.id},
              billing_status = 'active',
              subscription_started_at = COALESCE(subscription_started_at, NOW()),
              next_billing_date = ${periodEnd},
              updated_at = NOW()
          WHERE id = ${m.id}
        `;
        if (recipients.merchantEmail) {
          await sendTrialAlertEmail({
            SibApiV3Sdk,
            to: recipients.merchantEmail,
            subject: `🎉 Your ${m.business_name} Perkfinity subscription is now active!`,
            html: `<p>Hi <strong>${m.business_name}</strong>,</p><p>Your free trial period has completed and your subscription is now active on your card on file.</p>`
          });
        }
        convertedToPaid++;
      } catch (stripeErr) {
        console.error(`[EnforceTrials] Stripe charge failed for ${m.id}:`, stripeErr?.message || stripeErr);
        await sql`
          UPDATE "Merchant"
          SET billing_status = 'payment_failed',
              account_blocked = true,
              is_hidden = true,
              payment_failed_at = NOW(),
              payment_failure_reminder_count = 0,
              trial_paused_reason = 'payment_failed',
              updated_at = NOW()
          WHERE id = ${m.id}
        `;
        await sql`UPDATE "Campaign" SET status = 'expired', updated_at = NOW() WHERE merchant_id = ${m.id} AND status = 'active'`;
        await pingIndexNowRemove(m.business_name, m.business_presence, m.city);
        const failSubject = `🚨 Action Required: Payment Failed — ${m.business_name} Is Paused`;
        const failHtml = `<p>Hi <strong>${m.business_name}</strong>,</p><p>Your free trial ended and your card on file declined. Your public SEO page and new sign-ups are paused until you update payment in your dashboard.</p>`;
        if (recipients.merchantEmail) await sendTrialAlertEmail({ SibApiV3Sdk, to: recipients.merchantEmail, subject: failSubject, html: failHtml });
        if (recipients.repEmail) await sendTrialAlertEmail({ SibApiV3Sdk, to: recipients.repEmail, subject: `[Rep Alert] ${failSubject}`, html: `<p>${m.business_name} card declined on trial expiration — follow up via Rep Dashboard.</p>` });
        await sendTrialAlertEmail({ SibApiV3Sdk, to: recipients.adminEmail, subject: `[Admin Red Alert] ${failSubject}`, html: `<p>${m.business_name} (${m.id}) card declined on trial expiration and SEO visibility was hidden.</p>` });
        paymentFailedCount++;
      }
    } else {
      // Pre-Setup or No Card on File: cut off SEO + Map + App discovery immediately
      await sql`
        UPDATE "Merchant"
        SET is_hidden = true,
            trial_paused_reason = 'trial_days_expired',
            updated_at = NOW()
        WHERE id = ${m.id}
      `;
      await pingIndexNowRemove(m.business_name, m.business_presence, m.city);
      const pauseSubject = `🚨 Action Required: Your ${m.business_name} Free Trial Ended — Upgrade to Stay Live`;
      const pauseHtml = `
        <div style="font-family:'Helvetica Neue',Arial,sans-serif;max-width:520px;margin:0 auto;border:1px solid #fecaca;border-radius:14px;overflow:hidden;">
          <div style="background:#dc2626;padding:20px;text-align:center;color:#fff;font-size:20px;font-weight:800;">Perkfinity Notice</div>
          <div style="padding:24px;color:#1f2937;">
            <p style="font-size:14px;line-height:1.6;">Hi <strong>${m.business_name}</strong>,</p>
            <p style="font-size:14px;line-height:1.6;">Your free trial period has ended. Your public Google SEO page, map pin, and new member QR sign-ups are now paused (existing members can still redeem their saved welcome offer).</p>
            <p style="font-size:14px;line-height:1.6;">Upgrade inside your dashboard to restore full visibility immediately.</p>
            <div style="text-align:center;margin:20px 0;">
              <a href="https://www.perkfinity.net/dashboard.html" style="display:inline-block;background:#5b3fa5;color:#fff;font-weight:700;text-decoration:none;padding:12px 24px;border-radius:10px;">Upgrade Plan Now →</a>
            </div>
          </div>
        </div>`;
      if (recipients.merchantEmail) await sendTrialAlertEmail({ SibApiV3Sdk, to: recipients.merchantEmail, subject: pauseSubject, html: pauseHtml });
      if (recipients.repEmail) await sendTrialAlertEmail({ SibApiV3Sdk, to: recipients.repEmail, subject: `[Rep Alert] ${m.business_name} Trial Expired (Follow Up to Upgrade)`, html: `<p><strong>${m.business_name}</strong> free trial days expired cleanly and visibility was paused. Pinned to top of your Rep Dashboard for upgrade follow-up.</p>` });
      await sendTrialAlertEmail({ SibApiV3Sdk, to: recipients.adminEmail, subject: `[Admin Red Alert] ${m.business_name} Trial Expired (Hidden)`, html: `<p><strong>${m.business_name}</strong> (${m.id}) free trial days expired; <code>is_hidden = true</code> &amp; <code>trial_paused_reason = 'trial_days_expired'</code> set.</p>` });
      pausedNoCard++;
    }
  }

  return {
    warnings_sent: warningsSent,
    converted_to_paid: convertedToPaid,
    paused_no_card: pausedNoCard,
    payment_failed: paymentFailedCount
  };
}

module.exports = async (req, res) => {
  const cronSecret = process.env.CRON_SECRET;
  const authHeader = req.headers.authorization;
  if (cronSecret && authHeader !== `Bearer ${cronSecret}`) {
    return res.status(401).json({ success: false, error: 'Unauthorized' });
  }
  const DATABASE_URL = process.env.DATABASE_URL;
  if (!DATABASE_URL) {
    return res.status(500).json({ success: false, error: 'DATABASE_URL not configured' });
  }
  const sql = neon(DATABASE_URL);
  try {
    const stats = await runTrialEnforcement(sql);
    return res.status(200).json({ success: true, stats });
  } catch (err) {
    console.error('[EnforceTrials] Cron error:', err);
    return res.status(500).json({ success: false, error: err?.message || 'Internal server error' });
  }
};

module.exports.runTrialEnforcement = runTrialEnforcement;
