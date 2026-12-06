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

function getTierMemberCap(tier) {
  if (tier === 'online_starter') return 500;
  if (tier === 'online_growth') return 2500;
  if (tier === 'online_scale' || tier === 'free_for_life' || tier === 'tier1' || tier === 'enterprise') return null;
  return null;
}

function formatTrialTerms({ member_limit, billing_starts_at_member_count, trial_days } = {}) {
  const mCap = toPositiveIntOrNull(billing_starts_at_member_count ?? member_limit);
  const dCap = toPositiveIntOrNull(trial_days);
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
  const isPromoTrial = !hasPaidSub && Boolean(m.billing_starts_at_member_count || m.trial_ends_at || (m.trial_days && m.application_status === 'approved'));
  const isActivePresetupTrial = isPresetup && !hasPaidSub;

  const memberCount = parseInt(m.member_count || 0, 10) || 0;
  const effectiveCap = isActivePresetupTrial
    ? toPositiveIntOrNull(m.member_limit)
    : toPositiveIntOrNull(m.billing_starts_at_member_count);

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
    .map(item => ({ ...item.m, trial_alert: item.alert }));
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

  // 1. Capped active online paid tiers (Starter=500, Growth=2500)
  const cappedPaidTiers = ['online_starter', 'online_growth'];
  if (cappedPaidTiers.includes(tier) && merchant.member_limit && bs === 'active') {
    if (memberCount >= merchant.member_limit) {
      return { blocked: true, reason: 'paid_tier_cap' };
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

async function sendTrialAlertEmail({ SibApiV3Sdk, to, subject, html }) {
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
  getTierMemberCap,
  formatTrialTerms,
  isPresetupMerchant,
  computeTrialAlertState,
  sortMerchantsByTrialUrgency,
  shouldBlockNewMemberJoin,
  getMerchantAndRepRecipients,
  sendTrialAlertEmail
};
