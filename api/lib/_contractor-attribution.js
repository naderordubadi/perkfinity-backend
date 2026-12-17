/**
 * Shared helpers for contractor commission attribution lifecycle & Pacific-time calendar math.
 */

function getPacificYear(date = new Date()) {
  return Number(
    new Intl.DateTimeFormat('en-US', {
      timeZone: 'America/Los_Angeles',
      year: 'numeric',
    }).format(date)
  );
}

/**
 * Stamps commission_start_date and commission_end_date on the first qualifying payment
 * for a merchant's contractor attribution (idempotent: only acts when commission_start_date IS NULL).
 *
 * Uses Pacific calendar date ((NOW() AT TIME ZONE 'America/Los_Angeles')::date):
 *  - If a ContractorCompensationRule exists with non-null commission_duration_months: start + N months.
 *  - If a ContractorCompensationRule exists with NULL commission_duration_months (Ongoing): NULL.
 *  - If no ContractorCompensationRule exists yet (fallback): start + 12 months.
 */
async function startCommissionAttribution(sql, merchantId) {
  if (!merchantId) return [];
  return sql`
    UPDATE "ContractorMerchantAttribution" a
    SET commission_start_date = (NOW() AT TIME ZONE 'America/Los_Angeles')::date,
        commission_end_date = CASE
          WHEN r.id IS NULL
            THEN ((NOW() AT TIME ZONE 'America/Los_Angeles')::date + INTERVAL '12 months')::date
          WHEN r.commission_duration_months IS NOT NULL
            THEN ((NOW() AT TIME ZONE 'America/Los_Angeles')::date + make_interval(months => r.commission_duration_months))::date
          ELSE NULL
        END,
        updated_at = NOW()
    FROM (SELECT ${merchantId}::text AS target_merchant_id) m
    LEFT JOIN "ContractorCompensationRule" r
      ON r.contractor_id = (
        SELECT contractor_id FROM "ContractorMerchantAttribution"
        WHERE merchant_id = m.target_merchant_id LIMIT 1
      )
    WHERE a.merchant_id = m.target_merchant_id
      AND a.commission_start_date IS NULL
    RETURNING a.*
  `;
}

module.exports = {
  getPacificYear,
  startCommissionAttribution,
};
