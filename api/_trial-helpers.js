/**
 * backend/api/_trial-helpers.js
 *
 * Shared, unit-testable trial calculation, dual-trigger evaluation, urgency alert
 * prioritization, QR capacity guard, and notification helpers for MPB Task 5 (Task 7).
 */

const DAY_MS = 24 * 60 * 60 * 1000;

function toPositiveIntOrNull(val) {
  if (val === undefined || val === null || val === '') return null;
  const n = parseInt(val, 10);
  return Number.isFinite(n) && n > 0 ? n : null;
}

function toNonNegativeIntOrNull(val) {
  if (val === undefined || val === null || val === '' || typeof val === 'boolean') return null;
  const n = Number(val);
  if (!Number.isFinite(n) || n < 0) return null;
  return Math.floor(n);
}

function getTierMemberCap(tier) {
  if (tier === 'online_starter') return 500;
  if (tier === 'online_growth') return 2500;
  if (tier === 'online_scale' || tier === 'free_for_life' || tier === 'tier1' || tier === 'enterprise') return null;
  return null;
}

function formatTrialTerms({ member_limit, billing_starts_at_member_count, trial_days, subscription_tier } = {}) {
  if (toNonNegativeIntOrNull(trial_days) === 0) {
    return 'Immediate Paid Activation on Claim (0-day trial)';
  }
  const bCap = toPositiveIntOrNull(billing_starts_at_member_count);
  const rawMCap = toPositiveIntOrNull(member_limit);
  const dCap = toPositiveIntOrNull(trial_days);
  const tierDefaultCap = getTierMemberCap(subscription_tier || 'online_starter');
  // When no legacy auto-charge trigger is set and member_limit equals the standard Starter/Growth ceiling (500/2500) alongside trial_days,
  // describe it cleanly as a Days trial with plan capacity rather than a "whichever comes first" early billing trigger.
  if (!bCap && dCap && rawMCap && rawMCap === tierDefaultCap && (subscription_tier === 'online_starter' || subscription_tier === 'online_growth')) {
    return `First ${dCap} days Free (up to ${rawMCap} members)`;
  }
  const mCap = bCap ?? rawMCap;
  if (mCap && dCap) {
    return `First ${mCap} members or ${dCap} days Free — whichever comes first`;
  }
  if (mCap) {
    return `First ${mCap} members Free`;
  }
  if (dCap) {
    return `First ${dCap} days Free`;
  }
  return 'Standard Billing';
}

function isPresetupMerchant(m) {
  if (!m) return false;
  const tier = m.subscription_tier || m.tier || '';
  return Boolean(m.is_presetup || tier === 'presetup_50' || String(tier).startsWith('presetup'));
}

function isPresetupAwaitingCard(m) {
  if (!m) return false;
  return Boolean(
    isPresetupMerchant(m) &&
    !m.is_claimed &&
    m.require_card_on_claim &&
    m.claim_details_saved_at
  );
}

function computeTrialAlertState(m, now = new Date()) {
  if (!m) return { level: null, priority: 2, reason: null, label: null, daysRemaining: null, memberPct: null };

  const bs = (m.billing_status || '').toLowerCase();
  const tier = (m.subscription_tier || m.tier || '').toLowerCase();
  if (bs === 'deleted' || bs === 'cancelled' || tier === 'free_for_life' || m.billing_cycle === 'lifetime') {
    return { level: null, priority: 2, reason: null, label: null, daysRemaining: null, memberPct: null };
  }

  const nowMs = now instanceof Date ? now.getTime() : new Date(now).getTime();
  const isPresetup = isPresetupMerchant(m);
  const hasPaidSub = Boolean(m.stripe_subscription_id && bs === 'active');
  const tierDefaultCap = getTierMemberCap(tier);
  const rawMemberLimit = toPositiveIntOrNull(m.member_limit);
  const hasCustomOptionACap = Boolean(!hasPaidSub && !m.billing_starts_at_member_count && rawMemberLimit && tierDefaultCap && rawMemberLimit < tierDefaultCap);
  const isPromoTrial = !hasPaidSub && Boolean(
    m.billing_starts_at_member_count ||
    m.trial_ends_at ||
    (m.trial_days && m.application_status === 'approved') ||
    (bs === 'trial' && m.application_status === 'approved') ||
    hasCustomOptionACap
  );
  const isActivePresetupTrial = isPresetup && !hasPaidSub;

  const memberCount = parseInt(m.member_count || 0, 10) || 0;
  const hasSavedCard = Boolean(m.stripe_customer_id && m.stripe_payment_method_id);
  const effectiveCap = isActivePresetupTrial
    ? ((hasSavedCard && tierDefaultCap && rawMemberLimit === tierDefaultCap) ? null : rawMemberLimit)
    : (toPositiveIntOrNull(m.billing_starts_at_member_count) || (hasCustomOptionACap ? rawMemberLimit : null));

  const memberPct = effectiveCap ? Math.round((memberCount / effectiveCap) * 100) : null;
  let daysRemaining = null;
  if (m.trial_ends_at) {
    const endMs = new Date(m.trial_ends_at).getTime();
    if (!Number.isNaN(endMs)) {
      daysRemaining = Math.ceil((endMs - nowMs) / DAY_MS);
    }
  }

  // RED (priority 0): already paused, payment_failed, 100% member cap on unpaid trial, or 0 days left
  if (m.trial_paused_reason) {
    const reasonLabels = {
      member_cap: 'Trial Paused: Free Member Cap Reached',
      trial_days_expired: 'Trial Paused: Free Trial Days Expired',
      payment_failed: 'Account Paused: Auto-Billing Card Declined'
    };
    return {
      level: 'critical',
      priority: 0,
      reason: m.trial_paused_reason,
      label: reasonLabels[m.trial_paused_reason] || 'Trial Paused — Upgrade Needed',
      daysRemaining: daysRemaining !== null ? Math.max(0, daysRemaining) : null,
      memberPct
    };
  }

  if (bs === 'payment_failed') {
    return {
      level: 'critical',
      priority: 0,
      reason: 'payment_failed',
      label: 'Payment Failed — Follow Up to Reactivate',
      daysRemaining: daysRemaining !== null ? Math.max(0, daysRemaining) : null,
      memberPct
    };
  }

  if (isPresetupAwaitingCard(m)) {
    return {
      level: 'warning',
      priority: 1,
      reason: 'awaiting_card',
      label: 'Step 1 Claimed — Awaiting Card',
      daysRemaining,
      memberPct
    };
  }

  if (isActivePresetupTrial || isPromoTrial) {
    if (effectiveCap && memberCount >= effectiveCap) {
      return {
        level: 'critical',
        priority: 0,
        reason: 'member_cap',
        label: `At Free Member Cap (${memberCount}/${effectiveCap})`,
        daysRemaining,
        memberPct
      };
    }
    if (m.trial_ends_at && new Date(m.trial_ends_at).getTime() <= nowMs) {
      return {
        level: 'critical',
        priority: 0,
        reason: 'trial_days_expired',
        label: 'Free Trial Days Expired — Follow Up',
        daysRemaining: 0,
        memberPct
      };
    }

    // AMBER (priority 1): >= 80% member cap OR <= 5 days left (but still > 0)
    const hit80Pct = Boolean(effectiveCap && memberCount >= Math.ceil(effectiveCap * 0.8));
    const hit5Days = Boolean(daysRemaining !== null && daysRemaining > 0 && daysRemaining <= 5);
    if (hit80Pct || hit5Days) {
      const parts = [];
      if (hit80Pct) parts.push(`${memberCount}/${effectiveCap} members (${memberPct}%)`);
      if (hit5Days) parts.push(`${daysRemaining}d left`);
      return {
        level: 'warning',
        priority: 1,
        reason: hit80Pct && hit5Days ? 'approaching_both' : (hit80Pct ? 'approaching_member_cap' : 'approaching_trial_end'),
        label: `Trial Ending Soon: ${parts.join(' · ')}`,
        daysRemaining,
        memberPct
      };
    }
  }

  return { level: null, priority: 2, reason: null, label: null, daysRemaining, memberPct };
}

function sortMerchantsByTrialUrgency(merchants, now = new Date()) {
  if (!Array.isArray(merchants)) return [];
  return merchants
    .map((m, idx) => ({ m, idx, alert: m.trial_alert || computeTrialAlertState(m, now) }))
    .sort((a, b) => {
      if (a.alert.priority !== b.alert.priority) return a.alert.priority - b.alert.priority;
      return a.idx - b.idx;
    })
    .map(item => ({ ...item.m, awaiting_card: isPresetupAwaitingCard(item.m), trial_alert: item.alert }));
}

function shouldBlockNewMemberJoin(merchant, memberCount, isExistingMember = false, now = new Date()) {
  // Rule #6: Existing members who already joined BEFORE pause/limit can always pull up & redeem their saved perk!
  if (isExistingMember) {
    return { blocked: false, reason: null };
  }
  if (!merchant) return { blocked: false, reason: null };

  const tier = merchant.subscription_tier || '';
  const bs = merchant.billing_status || '';
  const hasPaidSub = Boolean(merchant.stripe_subscription_id && bs === 'active');
  const nowMs = now instanceof Date ? now.getTime() : new Date(now).getTime();

  // 1. Capped online tiers (Starter=500, Growth=2500) — enforced from Day 1 (both active & trial)
  // Grandfathered auto-charge promos (billing_starts_at_member_count set, e.g. STEMTREE=25) are NOT blocked at 25
  // so their real-time conversion trigger can fire at 25, while still respecting the hard plan tier ceiling (500/2500).
  const cappedPaidTiers = ['online_starter', 'online_growth'];
  const tierDefaultCap = getTierMemberCap(tier);
  const mLimit = toPositiveIntOrNull(merchant.member_limit);
  if (cappedPaidTiers.includes(tier) && !['deleted'].includes(bs.toLowerCase())) {
    if (hasPaidSub && mLimit && memberCount >= mLimit) {
      return { blocked: true, reason: 'paid_tier_cap' };
    }
    if (!hasPaidSub) {
      // Option A custom trial cap (smaller than plan ceiling, no legacy auto-charge trigger)
      if (!merchant.billing_starts_at_member_count && mLimit && tierDefaultCap && mLimit < tierDefaultCap && memberCount >= mLimit) {
        return { blocked: true, reason: 'member_cap' };
      }
      // Hard plan ceiling (500 Starter / 2,500 Growth) enforced even during free trial
      const effectivePlanCeiling = (!merchant.billing_starts_at_member_count && mLimit) ? mLimit : tierDefaultCap;
      if (effectivePlanCeiling && memberCount >= effectivePlanCeiling) {
        return { blocked: true, reason: 'paid_tier_cap' };
      }
    }
  }

  // 2. Unpaid Pre-Setup stores (member cap OR trial days expiration OR paused reason)
  if (isPresetupMerchant(merchant) && !hasPaidSub) {
    if (merchant.trial_paused_reason) {
      return { blocked: true, reason: merchant.trial_paused_reason };
    }
    if (merchant.member_limit && memberCount >= merchant.member_limit) {
      return { blocked: true, reason: 'member_cap' };
    }
    if (merchant.trial_ends_at && new Date(merchant.trial_ends_at).getTime() <= nowMs) {
      return { blocked: true, reason: 'trial_days_expired' };
    }
  }

  // 3. Paused promo trial awaiting reactivation
  if (merchant.trial_paused_reason && !hasPaidSub) {
    return { blocked: true, reason: merchant.trial_paused_reason };
  }

  return { blocked: false, reason: null };
}

async function getMerchantAndRepRecipients(sql, merchantId) {
  const [mu] = await sql`SELECT email FROM "MerchantUser" WHERE merchant_id = ${merchantId} ORDER BY CASE WHEN role = 'owner' THEN 0 ELSE 1 END LIMIT 1`;
  const [rep] = await sql`
    SELECT c.email, c.full_name
    FROM "ContractorMerchantAttribution" a
    JOIN "Contractor" c ON c.id = a.contractor_id
    WHERE a.merchant_id = ${merchantId} AND c.status = 'active'
    LIMIT 1
  `.catch(() => [null]);

  return {
    merchantEmail: mu?.email || null,
    repEmail: rep?.email || null,
    repName: rep?.full_name || null,
    adminEmail: process.env.ADMIN_EMAIL || 'admin@perkfinity.net'
  };
}

function escapeHtml(str) {
  return String(str == null ? '' : str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function getTrialPlanPricingMeta(tier, billingCycle) {
  const rawTier = String(tier || '').toLowerCase();
  const effectiveTier = (
    !rawTier ||
    ['presetup_50', 'trial', 'free'].includes(rawTier) ||
    rawTier.startsWith('presetup')
  )
    ? 'online_starter'
    : rawTier;

  const catalog = {
    tier1:          { planName: 'Connect', monthlyAmount: '$29.99',  annualAmount: '$305.89'   },
    online_starter: { planName: 'Starter', monthlyAmount: '$149.00', annualAmount: '$1,519.80' },
    online_growth:  { planName: 'Growth',  monthlyAmount: '$299.00', annualAmount: '$3,049.80' },
    online_scale:   { planName: 'Scale',   monthlyAmount: '$499.00', annualAmount: '$5,089.80' }
  };
  const entry = catalog[effectiveTier] || catalog.online_starter;
  const isAnnual = String(billingCycle || '').toLowerCase() === 'annual';
  const cycleNoun = isAnnual ? 'year' : 'month';
  const cycleAdjective = isAnnual ? 'Annual' : 'Monthly';
  const amountFormatted = isAnnual ? entry.annualAmount : entry.monthlyAmount;
  const rateLabel = `${amountFormatted}/${cycleNoun}`;
  const manageBillingUrl = 'https://www.perkfinity.net/dashboard.html?tab=billing';

  return {
    effectiveTier,
    planName: entry.planName,
    isAnnual,
    cycleNoun,
    cycleAdjective,
    amountFormatted,
    rateLabel,
    manageBillingUrl
  };
}

function buildPostClaimArlConfirmationEmail({
  businessName,
  ownerName,
  tier,
  billingCycle,
  trialDays,
  trialEndsAt,
  memberLimit
}) {
  const meta = getTrialPlanPricingMeta(tier, billingCycle);
  const safeBiz = escapeHtml(businessName || 'Your Business');
  const safeOwner = escapeHtml(ownerName || businessName || 'Business Owner');
  const tDays = toPositiveIntOrNull(trialDays) || 60;
  const cap = toPositiveIntOrNull(memberLimit) || getTierMemberCap(meta.effectiveTier) || 500;
  const endDt = trialEndsAt ? new Date(trialEndsAt) : new Date(Date.now() + tDays * DAY_MS);
  const firstChargeDateLabel = endDt.toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric' });

  const subject = `✅ Free Trial Confirmed: ${businessName || 'Your Business'} — Perkfinity ${meta.planName} ($0.00 Charged Today)`;
  const html = `
    <div style="font-family:'Helvetica Neue',Arial,sans-serif;max-width:560px;margin:0 auto;border:1px solid #e5e7eb;border-radius:16px;overflow:hidden;background:#ffffff;">
      <div style="background:linear-gradient(135deg,#5b3fa5,#7c5cbf);padding:26px 28px;text-align:center;color:#ffffff;">
        <div style="font-size:22px;font-weight:900;letter-spacing:-0.4px;">Perkfinity</div>
        <div style="font-size:13px;opacity:0.9;margin-top:4px;">Subscription &amp; Free Trial Confirmation</div>
      </div>
      <div style="padding:26px 28px;color:#1f2937;">
        <h2 style="margin:0 0 12px;color:#111827;font-size:19px;">🎉 Welcome, ${safeOwner}! Your ${tDays}-Day Free Trial is Active</h2>
        <p style="font-size:14px;line-height:1.6;margin:0 0 16px;">
          Your business profile for <strong>${safeBiz}</strong> is now claimed and live on Perkfinity. Please retain this email for your records as confirmation of your free trial and automatic renewal terms.
        </p>

        <div style="background:#f8fafc;border:1.5px solid #e2e8f0;border-radius:12px;padding:16px 18px;margin-bottom:18px;">
          <table style="width:100%;border-collapse:collapse;font-size:13.5px;line-height:1.55;">
            <tr>
              <td style="padding:6px 0;color:#64748b;font-weight:700;">Charged Today</td>
              <td style="padding:6px 0;color:#16a34a;font-weight:900;text-align:right;">$0.00</td>
            </tr>
            <tr>
              <td style="padding:6px 0;color:#64748b;font-weight:700;border-top:1px solid #e2e8f0;">Free Trial Length</td>
              <td style="padding:6px 0;color:#111827;font-weight:800;text-align:right;border-top:1px solid #e2e8f0;">${tDays} Days (up to ${cap.toLocaleString()} active members)</td>
            </tr>
            <tr>
              <td style="padding:6px 0;color:#64748b;font-weight:700;border-top:1px solid #e2e8f0;">Selected Post-Trial Plan</td>
              <td style="padding:6px 0;color:#111827;font-weight:800;text-align:right;border-top:1px solid #e2e8f0;">Perkfinity ${meta.planName} (${meta.cycleAdjective})</td>
            </tr>
            <tr>
              <td style="padding:6px 0;color:#64748b;font-weight:700;border-top:1px solid #e2e8f0;">First Scheduled Billing Date</td>
              <td style="padding:6px 0;color:#5b3fa5;font-weight:900;text-align:right;border-top:1px solid #e2e8f0;">${firstChargeDateLabel}</td>
            </tr>
            <tr>
              <td style="padding:6px 0;color:#64748b;font-weight:700;border-top:1px solid #e2e8f0;">Recurring Renewal Rate</td>
              <td style="padding:6px 0;color:#111827;font-weight:800;text-align:right;border-top:1px solid #e2e8f0;">${meta.rateLabel} + applicable tax</td>
            </tr>
          </table>
        </div>

        <div style="background:#fffbeb;border:1.5px solid #fde68a;border-radius:12px;padding:14px 16px;margin-bottom:18px;font-size:13px;color:#78350f;line-height:1.55;">
          <strong>Automatic Renewal &amp; Cancellation Policy:</strong> Unless you cancel before <strong>${firstChargeDateLabel}</strong>, your Perkfinity ${meta.planName} (${meta.cycleAdjective}) subscription will begin automatically on <strong>${firstChargeDateLabel}</strong> and your saved payment card will be charged <strong>${meta.rateLabel}</strong> (plus applicable tax), renewing automatically every ${meta.cycleNoun} until canceled.<br><br>
          <strong>How to Switch Cycle or Cancel in 1 Click:</strong> You can switch between Monthly and Annual (Save 15%), update your payment card, or cancel your free trial anytime before <strong>${firstChargeDateLabel}</strong> for <strong>$0.00</strong> in 1 click inside <strong>Dashboard → Billing</strong>, or by emailing <a href="mailto:support@perkfinity.net" style="color:#5b3fa5;font-weight:700;">support@perkfinity.net</a>.
        </div>

        <div style="text-align:center;margin:22px 0 10px;">
          <a href="${meta.manageBillingUrl}" style="display:inline-block;background:#5b3fa5;color:#ffffff;font-weight:800;font-size:14px;text-decoration:none;padding:13px 26px;border-radius:10px;">Manage or Cancel Trial in Billing →</a>
        </div>
      </div>
    </div>`;

  return { subject, html, meta, firstChargeDateLabel };
}

function buildImmediateClaimArlConfirmationEmail({
  businessName,
  ownerName,
  tier,
  billingCycle,
  nextBillingDate,
  memberLimit
}) {
  const meta = getTrialPlanPricingMeta(tier, billingCycle);
  const safeBiz = escapeHtml(businessName || 'Your Business');
  const safeOwner = escapeHtml(ownerName || businessName || 'Business Owner');
  const cap = toPositiveIntOrNull(memberLimit) || getTierMemberCap(meta.effectiveTier) || 500;
  const fallbackNext = new Date();
  if (meta.isAnnual) fallbackNext.setFullYear(fallbackNext.getFullYear() + 1);
  else fallbackNext.setMonth(fallbackNext.getMonth() + 1);
  const nextDt = nextBillingDate ? new Date(nextBillingDate) : fallbackNext;
  const nextBillingDateLabel = nextDt.toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric' });

  const subject = `✅ Subscription Activated: ${businessName || 'Your Business'} — Perkfinity ${meta.planName} (${meta.rateLabel})`;
  const html = `
    <div style="font-family:'Helvetica Neue',Arial,sans-serif;max-width:560px;margin:0 auto;border:1px solid #e5e7eb;border-radius:16px;overflow:hidden;background:#ffffff;">
      <div style="background:linear-gradient(135deg,#5b3fa5,#7c5cbf);padding:26px 28px;text-align:center;color:#ffffff;">
        <div style="font-size:22px;font-weight:900;letter-spacing:-0.4px;">Perkfinity</div>
        <div style="font-size:13px;opacity:0.9;margin-top:4px;">Subscription Confirmation &amp; Automatic Renewal Terms</div>
      </div>
      <div style="padding:26px 28px;color:#1f2937;">
        <h2 style="margin:0 0 12px;color:#111827;font-size:19px;">🎉 Welcome, ${safeOwner}! Your Perkfinity ${meta.planName} Plan is Active</h2>
        <p style="font-size:14px;line-height:1.6;margin:0 0 16px;">
          Your business profile for <strong>${safeBiz}</strong> is now claimed, active, and live on Perkfinity. Please retain this email for your records as confirmation of your subscription and automatic renewal terms.
        </p>

        <div style="background:#f8fafc;border:1.5px solid #e2e8f0;border-radius:12px;padding:16px 18px;margin-bottom:18px;">
          <table style="width:100%;border-collapse:collapse;font-size:13.5px;line-height:1.55;">
            <tr>
              <td style="padding:6px 0;color:#64748b;font-weight:700;">Active Plan</td>
              <td style="padding:6px 0;color:#111827;font-weight:800;text-align:right;">Perkfinity ${meta.planName} (${meta.cycleAdjective}) — up to ${cap.toLocaleString()} members</td>
            </tr>
            <tr>
              <td style="padding:6px 0;color:#64748b;font-weight:700;border-top:1px solid #e2e8f0;">Billed Today</td>
              <td style="padding:6px 0;color:#16a34a;font-weight:900;text-align:right;border-top:1px solid #e2e8f0;">${meta.amountFormatted} + applicable tax</td>
            </tr>
            <tr>
              <td style="padding:6px 0;color:#64748b;font-weight:700;border-top:1px solid #e2e8f0;">Next Renewal Date</td>
              <td style="padding:6px 0;color:#5b3fa5;font-weight:900;text-align:right;border-top:1px solid #e2e8f0;">${nextBillingDateLabel}</td>
            </tr>
            <tr>
              <td style="padding:6px 0;color:#64748b;font-weight:700;border-top:1px solid #e2e8f0;">Recurring Renewal Rate</td>
              <td style="padding:6px 0;color:#111827;font-weight:800;text-align:right;border-top:1px solid #e2e8f0;">${meta.rateLabel} + applicable tax</td>
            </tr>
          </table>
        </div>

        <div style="background:#fffbeb;border:1.5px solid #fde68a;border-radius:12px;padding:14px 16px;margin-bottom:18px;font-size:13px;color:#78350f;line-height:1.55;">
          <strong>Automatic Renewal &amp; Cancellation Policy:</strong> Your Perkfinity ${meta.planName} (${meta.cycleAdjective}) subscription renews automatically every ${meta.cycleNoun} at <strong>${meta.rateLabel}</strong> (plus applicable tax) until canceled. You can update your payment card, download invoices, or cancel future renewals anytime online inside <strong>Dashboard → Billing</strong>, or by emailing <a href="mailto:support@perkfinity.net" style="color:#5b3fa5;font-weight:700;">support@perkfinity.net</a>.
        </div>

        <div style="text-align:center;margin:22px 0 10px;">
          <a href="${meta.manageBillingUrl}" style="display:inline-block;background:#5b3fa5;color:#ffffff;font-weight:800;font-size:14px;text-decoration:none;padding:13px 26px;border-radius:10px;">Open Billing &amp; Receipts →</a>
        </div>
      </div>
    </div>`;

  return { subject, html, meta, nextBillingDateLabel };
}

function buildFiveDayTrialWarningEmail({
  businessName,
  tier,
  billingCycle,
  trialEndsAt,
  hasSavedCard
}) {
  const meta = getTrialPlanPricingMeta(tier, billingCycle);
  const safeBiz = escapeHtml(businessName || 'Your Business');
  const endDt = trialEndsAt ? new Date(trialEndsAt) : new Date();
  const endDateLabel = endDt.toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric' });

  if (!hasSavedCard) {
    const subject = `⏳ Heads Up: Your Perkfinity free trial for ${businessName || 'Your Business'} ends on ${endDateLabel}`;
    const html = `
      <div style="font-family:'Helvetica Neue',Arial,sans-serif;max-width:540px;margin:0 auto;border:1px solid #e5e7eb;border-radius:14px;overflow:hidden;background:#ffffff;">
        <div style="background:linear-gradient(135deg,#5b3fa5,#7c5cbf);padding:24px;text-align:center;color:#ffffff;font-size:22px;font-weight:800;">Perkfinity</div>
        <div style="padding:24px;color:#1f2937;">
          <h2 style="margin:0 0 12px;color:#b45309;font-size:18px;">⏳ Your Free Trial Ends on ${endDateLabel}</h2>
          <p style="font-size:14px;line-height:1.6;">Hi <strong>${safeBiz}</strong>,</p>
          <p style="font-size:14px;line-height:1.6;">Your Perkfinity free trial window is scheduled to end on <strong>${endDateLabel}</strong>.</p>
          <p style="font-size:14px;line-height:1.6;">Select a plan inside <strong>Dashboard → Billing</strong> before <strong>${endDateLabel}</strong> so your public directory listing, map pin, and new QR member sign-ups stay uninterrupted.</p>
          <div style="text-align:center;margin:22px 0 8px;">
            <a href="${meta.manageBillingUrl}" style="display:inline-block;background:#5b3fa5;color:#ffffff;font-weight:800;text-decoration:none;padding:12px 24px;border-radius:10px;">Open Dashboard Billing →</a>
          </div>
        </div>
      </div>`;
    return { subject, html, meta, endDateLabel };
  }

  const subject = `⏳ Reminder: Your Perkfinity ${meta.planName} free trial ends on ${endDateLabel} (${meta.rateLabel})`;
  const html = `
    <div style="font-family:'Helvetica Neue',Arial,sans-serif;max-width:560px;margin:0 auto;border:1px solid #e5e7eb;border-radius:16px;overflow:hidden;background:#ffffff;">
      <div style="background:linear-gradient(135deg,#5b3fa5,#7c5cbf);padding:24px 28px;text-align:center;color:#ffffff;">
        <div style="font-size:22px;font-weight:900;">Perkfinity</div>
        <div style="font-size:13px;opacity:0.9;margin-top:3px;">Upcoming Free Trial Renewal Notice</div>
      </div>
      <div style="padding:24px 28px;color:#1f2937;">
        <h2 style="margin:0 0 12px;color:#b45309;font-size:18.5px;">⏳ Your Free Trial Ends on ${endDateLabel}</h2>
        <p style="font-size:14px;line-height:1.6;margin:0 0 14px;">Hi <strong>${safeBiz}</strong>,</p>
        <p style="font-size:14px;line-height:1.6;margin:0 0 16px;">
          This is a friendly reminder that your Perkfinity free trial ends on <strong>${endDateLabel}</strong>.
        </p>

        <div style="background:#f8fafc;border:1.5px solid #e2e8f0;border-radius:12px;padding:15px 17px;margin-bottom:16px;font-size:13.5px;line-height:1.6;">
          <div><strong>Scheduled Plan:</strong> Perkfinity ${meta.planName} (${meta.cycleAdjective})</div>
          <div><strong>Automatic Charge Date:</strong> ${endDateLabel}</div>
          <div><strong>Renewal Amount:</strong> <strong>${meta.rateLabel}</strong> (plus applicable tax), renewing every ${meta.cycleNoun} until canceled</div>
        </div>

        <p style="font-size:13.5px;line-height:1.6;color:#374151;margin:0 0 18px;">
          <strong>Want to switch Monthly ↔ Annual or cancel before billing starts?</strong> You can switch to Annual (Save 15%) or Monthly, update your card on file, or cancel in 1 click for <strong>$0.00</strong> anytime before <strong>${endDateLabel}</strong> in <strong>Dashboard → Billing</strong> (or email <a href="mailto:support@perkfinity.net" style="color:#5b3fa5;font-weight:700;">support@perkfinity.net</a>).
        </p>

        <div style="text-align:center;margin:22px 0 8px;">
          <a href="${meta.manageBillingUrl}" style="display:inline-block;background:#5b3fa5;color:#ffffff;font-weight:800;font-size:14px;text-decoration:none;padding:13px 26px;border-radius:10px;">Manage or Cancel Trial in Billing →</a>
        </div>
      </div>
    </div>`;

  return { subject, html, meta, endDateLabel };
}

async function sendTrialAlertEmail({ SibApiV3Sdk, to, subject, html }) {
  if (typeof sendTrialAlertEmail._testCapture === 'function' && to) {
    try { sendTrialAlertEmail._testCapture({ to, subject, html }); } catch (_) {}
  }
  const BREVO_KEY = process.env.BREVO_API_KEY;
  if (!BREVO_KEY || !to || process.env.NODE_ENV === 'test') return false;
  try {
    const client = SibApiV3Sdk.ApiClient.instance;
    client.authentications['api-key'].apiKey = BREVO_KEY;
    const emailApi = new SibApiV3Sdk.TransactionalEmailsApi();
    const emailObj = new SibApiV3Sdk.SendSmtpEmail();
    emailObj.sender = { name: 'Perkfinity Support', email: 'support@perkfinity.net' };
    emailObj.to = Array.isArray(to) ? to.map(e => ({ email: e })) : [{ email: to }];
    emailObj.subject = subject;
    emailObj.htmlContent = html;
    await emailApi.sendTransacEmail(emailObj);
    return true;
  } catch (err) {
    console.error('[TrialEmail] Failed to send:', err?.message || err);
    return false;
  }
}

module.exports = {
  DAY_MS,
  toPositiveIntOrNull,
  toNonNegativeIntOrNull,
  getTierMemberCap,
  formatTrialTerms,
  isPresetupMerchant,
  isPresetupAwaitingCard,
  computeTrialAlertState,
  sortMerchantsByTrialUrgency,
  shouldBlockNewMemberJoin,
  getMerchantAndRepRecipients,
  getTrialPlanPricingMeta,
  buildPostClaimArlConfirmationEmail,
  buildImmediateClaimArlConfirmationEmail,
  buildFiveDayTrialWarningEmail,
  sendTrialAlertEmail
};
