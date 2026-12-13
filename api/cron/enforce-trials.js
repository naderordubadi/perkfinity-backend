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
  buildFiveDayTrialWarningEmail,
  sendTrialAlertEmail
} = require('../_trial-helpers');
const { ensureStripeCustomerTaxAddress } = require('../lib/_stripe-tax');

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
           member_limit, subscription_tier, billing_cycle, is_presetup,
           stripe_customer_id, stripe_payment_method_id
    FROM "Merchant"
    WHERE trial_ends_at IS NOT NULL
      AND trial_ends_at > NOW()
      AND trial_ends_at <= NOW() + INTERVAL '5 days'
      AND trial_warning_sent_at IS NULL
      AND (trial_paused_reason IS NULL OR (trial_paused_reason = 'member_cap' AND stripe_customer_id IS NOT NULL AND stripe_payment_method_id IS NOT NULL))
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
    const hasSavedCard = Boolean(m.stripe_customer_id && m.stripe_payment_method_id);
    const { subject, html, meta, endDateLabel } = buildFiveDayTrialWarningEmail({
      businessName: m.business_name,
      tier: m.subscription_tier,
      billingCycle: m.billing_cycle,
      trialEndsAt: m.trial_ends_at,
      hasSavedCard
    });
    if (recipients.merchantEmail) await sendTrialAlertEmail({ SibApiV3Sdk, to: recipients.merchantEmail, subject, html });
    if (recipients.repEmail) {
      const repDetail = hasSavedCard
        ? `Card on file — scheduled to auto-convert to <strong>Perkfinity ${meta.planName} (${meta.rateLabel})</strong> on <strong>${endDateLabel}</strong> unless canceled.`
        : `No card on file — public store &amp; new QR joins will pause on <strong>${endDateLabel}</strong> unless they add a plan.`;
      await sendTrialAlertEmail({
        SibApiV3Sdk,
        to: recipients.repEmail,
        subject: `[Rep Follow-Up] ${m.business_name} trial ends ${endDateLabel}`,
        html: `<p>Hi ${recipients.repName || 'Partner'},</p><p><strong>${m.business_name}</strong> has reached the 5-day trial warning window (ends <strong>${endDateLabel}</strong>). ${repDetail}</p><p>Check your <a href="https://www.perkfinity.net/reps/">Rep Dashboard</a> to follow up.</p>`
      });
    }
    warningsSent++;
  }

  // ── STAGE 2: Expired Trial Enforcement (trial_ends_at <= NOW()) ──
  const expiredMerchants = await sql`
    SELECT m.id, m.business_name, m.business_presence, m.subscription_tier, m.billing_cycle,
           m.stripe_customer_id, m.stripe_payment_method_id, m.trial_days, m.trial_ends_at,
           m.trial_paused_reason, m.is_presetup, ml.city
    FROM "Merchant" m
    LEFT JOIN "MerchantLocation" ml ON ml.merchant_id = m.id AND ml.is_active = true
    WHERE m.trial_ends_at IS NOT NULL
      AND m.trial_ends_at <= NOW()
      AND (m.trial_paused_reason IS NULL OR (m.trial_paused_reason = 'member_cap' AND m.stripe_customer_id IS NOT NULL AND m.stripe_payment_method_id IS NOT NULL))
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
    const hasCardOnFile = Boolean(m.stripe_customer_id && m.stripe_payment_method_id && stripeClient);
    const effectiveTier = (!m.subscription_tier || m.subscription_tier === 'presetup_50' || String(m.subscription_tier).startsWith('presetup'))
      ? 'online_starter'
      : m.subscription_tier;
    const priceId = resolveStripePriceId(effectiveTier, m.billing_cycle || 'monthly');

    if (hasCardOnFile && priceId) {
      try {
        const endDateKey = m.trial_ends_at ? new Date(m.trial_ends_at).toISOString().slice(0, 10) : 'now';
        const canAutoTax = await ensureStripeCustomerTaxAddress(stripeClient, sql, m.id, m.stripe_customer_id);
        const sub = await stripeClient.subscriptions.create(
          {
            customer: m.stripe_customer_id,
            items: [{ price: priceId }],
            default_payment_method: m.stripe_payment_method_id,
            payment_behavior: 'error_if_incomplete',
            ...(canAutoTax ? { automatic_tax: { enabled: true } } : {}),
            metadata: { merchant_id: m.id, trigger: 'trial_days_expired', billing_cycle: m.billing_cycle || 'monthly' }
          },
          { idempotencyKey: `trial-exp-${m.id}-${endDateKey}` }
        );
        if (sub.status && !['active', 'trialing'].includes(sub.status)) {
          throw new Error(`Subscription payment incomplete (status: ${sub.status})`);
        }
        const nextCap = getTierMemberCap(effectiveTier);
        const rawPeriodSec = Number(sub.current_period_end || sub.items?.data?.[0]?.current_period_end || 0);
        const fallbackEnd = new Date();
        if ((m.billing_cycle || '').toLowerCase() === 'annual') fallbackEnd.setFullYear(fallbackEnd.getFullYear() + 1);
        else fallbackEnd.setMonth(fallbackEnd.getMonth() + 1);
        const periodEnd = (Number.isFinite(rawPeriodSec) && rawPeriodSec > 0)
          ? new Date(rawPeriodSec * 1000)
          : fallbackEnd;
        await sql`
          UPDATE "Merchant"
          SET billing_starts_at_member_count = NULL,
              subscription_tier = ${effectiveTier},
              trial_days = NULL,
              trial_ends_at = NULL,
              trial_warning_sent_at = NULL,
              trial_paused_reason = NULL,
              is_hidden = false,
              account_blocked = false,
              member_limit = ${nextCap},
              member_cap_notified = false,
              stripe_subscription_id = ${sub.id},
              billing_status = 'active',
              subscription_started_at = COALESCE(subscription_started_at, NOW()),
              next_billing_date = ${periodEnd},
              updated_at = NOW()
          WHERE id = ${m.id} AND stripe_subscription_id IS NULL
        `;
        await sql`
          UPDATE "Campaign"
          SET status = 'active', updated_at = NOW()
          WHERE merchant_id = ${m.id} AND campaign_type = 'initial' AND status = 'expired'
        `;
        await sql`
          UPDATE "ContractorMerchantAttribution"
          SET commission_start_date = NOW(), updated_at = NOW()
          WHERE merchant_id = ${m.id} AND commission_start_date IS NULL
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
