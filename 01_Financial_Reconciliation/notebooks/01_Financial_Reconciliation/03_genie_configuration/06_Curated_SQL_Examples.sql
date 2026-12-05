-- Databricks SQL examples for the documented lab batch and currency.
-- Run statements individually after building both governed views.
-- Results depend on the current fact state. Reviewed against the exported
-- view SQL and validation notebook. Databricks execution was not performed.

-- 1. Overall Source-to-Gold reconciliation status
SELECT
    reconciliation_path,
    batch_id,
    currency_code,
    SUM(source_gwp) AS source_gwp,
    SUM(target_gwp) AS target_gwp,
    SUM(net_gwp_variance) AS net_gwp_variance,
    SUM(absolute_gwp_variance) AS absolute_gwp_variance,
    SUM(transaction_variance) AS transaction_variance,
    SUM(exception_count) AS exception_count,
    SUM(source_records) AS source_records,
    SUM(target_records) AS target_records,
    SUM(record_variance) AS record_variance,
    SUM(source_transactions) AS source_transactions,
    SUM(target_transactions) AS target_transactions,
    CASE
        WHEN SUM(exception_count) = 0
         AND SUM(record_variance) = 0
         AND SUM(transaction_variance) = 0
         AND SUM(net_gwp_variance) = 0
         AND SUM(absolute_gwp_variance) = 0
        THEN 'PASS'
        ELSE 'FAIL'
    END AS reconciliation_status
FROM insurance_genie.gold.vw_financial_reconciliation_summary
WHERE batch_id = 'FIN_BATCH_20260630_001'
  AND currency_code = 'USD'
  AND reconciliation_path = 'SOURCE_TO_GOLD'
GROUP BY reconciliation_path, batch_id, currency_code
ORDER BY reconciliation_path, batch_id, currency_code;

-- 2. Monthly Source-to-Gold GWP comparison
SELECT
    reconciliation_path,
    batch_id,
    currency_code,
    accounting_period,
    SUM(source_gwp) AS source_gwp,
    SUM(target_gwp) AS target_gwp,
    SUM(net_gwp_variance) AS net_gwp_variance,
    SUM(absolute_gwp_variance) AS absolute_gwp_variance,
    SUM(transaction_variance) AS transaction_variance,
    SUM(exception_count) AS exception_count
FROM insurance_genie.gold.vw_financial_reconciliation_summary
WHERE batch_id = 'FIN_BATCH_20260630_001'
  AND currency_code = 'USD'
  AND reconciliation_path = 'SOURCE_TO_GOLD'
GROUP BY reconciliation_path, batch_id, currency_code, accounting_period
ORDER BY reconciliation_path, batch_id, currency_code, accounting_period;

-- 3. Reconciliation paths with discrepancies
SELECT
    reconciliation_path,
    batch_id,
    currency_code,
    SUM(source_gwp) AS source_gwp,
    SUM(target_gwp) AS target_gwp,
    SUM(net_gwp_variance) AS net_gwp_variance,
    SUM(absolute_gwp_variance) AS absolute_gwp_variance,
    SUM(transaction_variance) AS transaction_variance,
    SUM(exception_count) AS exception_count
FROM insurance_genie.gold.vw_financial_reconciliation_summary
WHERE batch_id = 'FIN_BATCH_20260630_001'
  AND currency_code = 'USD'
GROUP BY reconciliation_path, batch_id, currency_code
HAVING SUM(exception_count) > 0
ORDER BY absolute_gwp_variance DESC, reconciliation_path, batch_id, currency_code;

-- 4. Source-to-Gold discrepancies by source system and line of business
SELECT
    reconciliation_path,
    batch_id,
    currency_code,
    source_system,
    line_of_business,
    SUM(source_gwp) AS source_gwp,
    SUM(target_gwp) AS target_gwp,
    SUM(net_gwp_variance) AS net_gwp_variance,
    SUM(absolute_gwp_variance) AS absolute_gwp_variance,
    SUM(transaction_variance) AS transaction_variance,
    SUM(exception_count) AS exception_count
FROM insurance_genie.gold.vw_financial_reconciliation_summary
WHERE batch_id = 'FIN_BATCH_20260630_001'
  AND currency_code = 'USD'
  AND reconciliation_path = 'SOURCE_TO_GOLD'
GROUP BY reconciliation_path, batch_id, currency_code, source_system, line_of_business
HAVING SUM(exception_count) > 0
ORDER BY absolute_gwp_variance DESC, reconciliation_path, batch_id, currency_code, source_system, line_of_business;

-- 5. Missing, duplicate, or unexpected Bronze-to-Silver comparison keys
-- Separate flags preserve overlaps, such as a duplicate Bronze key missing in Silver.
WITH stage_keys AS (
    SELECT
        data_stage,
        batch_id,
        accounting_period,
        source_system,
        line_of_business,
        state,
        transaction_type,
        currency_code,
        transaction_id,
        COUNT(*) AS record_count
    FROM insurance_genie.gold.vw_financial_reconciliation
    WHERE batch_id = 'FIN_BATCH_20260630_001'
      AND currency_code = 'USD'
      AND data_stage IN ('BRONZE', 'SILVER')
    GROUP BY data_stage, batch_id, accounting_period, source_system, line_of_business,
             state, transaction_type, currency_code, transaction_id
),
bronze AS (
    SELECT * FROM stage_keys WHERE data_stage = 'BRONZE'
),
silver AS (
    SELECT * FROM stage_keys WHERE data_stage = 'SILVER'
)
SELECT
    COALESCE(b.batch_id, s.batch_id) AS batch_id,
    COALESCE(b.accounting_period, s.accounting_period) AS accounting_period,
    COALESCE(b.source_system, s.source_system) AS source_system,
    COALESCE(b.line_of_business, s.line_of_business) AS line_of_business,
    COALESCE(b.state, s.state) AS state,
    COALESCE(b.transaction_type, s.transaction_type) AS transaction_type,
    COALESCE(b.currency_code, s.currency_code) AS currency_code,
    COALESCE(b.transaction_id, s.transaction_id) AS transaction_id,
    COALESCE(b.record_count, 0) AS bronze_records,
    COALESCE(s.record_count, 0) AS silver_records,
    s.record_count IS NULL AS is_missing_in_silver,
    b.record_count IS NULL AS is_unexpected_in_silver,
    (COALESCE(b.record_count, 0) > 1
     OR COALESCE(s.record_count, 0) > 1) AS is_duplicate_key
FROM bronze b
FULL OUTER JOIN silver s
    ON b.batch_id <=> s.batch_id
   AND b.accounting_period <=> s.accounting_period
   AND b.source_system <=> s.source_system
   AND b.line_of_business <=> s.line_of_business
   AND b.state <=> s.state
   AND b.transaction_type <=> s.transaction_type
   AND b.currency_code <=> s.currency_code
   AND b.transaction_id <=> s.transaction_id
WHERE b.record_count IS NULL
   OR s.record_count IS NULL
   OR b.record_count > 1
   OR s.record_count > 1
ORDER BY source_system, transaction_id, accounting_period,
         line_of_business, state, transaction_type;

-- 6. Matched Source-to-Gold comparison keys with different premium totals
-- Presence or reporting dimension changes belong to missing/unexpected analysis.
-- Apply the summary view's zero fallback to null totals and expose null counts.
WITH stage_keys AS (
    SELECT
        data_stage,
        batch_id,
        accounting_period,
        source_system,
        line_of_business,
        state,
        transaction_type,
        currency_code,
        transaction_id,
        COUNT(*) AS record_count,
        SUM(premium_amount) AS total_gwp,
        COUNT_IF(premium_amount IS NULL) AS null_premium_count
    FROM insurance_genie.gold.vw_financial_reconciliation
    WHERE batch_id = 'FIN_BATCH_20260630_001'
      AND currency_code = 'USD'
      AND data_stage IN ('SOURCE', 'GOLD')
    GROUP BY data_stage, batch_id, accounting_period, source_system, line_of_business,
             state, transaction_type, currency_code, transaction_id
),
source_keys AS (
    SELECT * FROM stage_keys WHERE data_stage = 'SOURCE'
),
gold_keys AS (
    SELECT * FROM stage_keys WHERE data_stage = 'GOLD'
)
SELECT
    s.batch_id,
    s.accounting_period,
    s.source_system,
    s.line_of_business,
    s.state,
    s.transaction_type,
    s.currency_code,
    s.transaction_id,
    s.record_count AS source_records,
    g.record_count AS gold_records,
    s.null_premium_count AS source_null_premium_rows,
    g.null_premium_count AS gold_null_premium_rows,
    COALESCE(s.total_gwp, 0) AS source_gwp,
    COALESCE(g.total_gwp, 0) AS gold_gwp,
    COALESCE(g.total_gwp, 0) - COALESCE(s.total_gwp, 0) AS net_gwp_variance
FROM source_keys s
INNER JOIN gold_keys g
    ON s.batch_id <=> g.batch_id
   AND s.accounting_period <=> g.accounting_period
   AND s.source_system <=> g.source_system
   AND s.line_of_business <=> g.line_of_business
   AND s.state <=> g.state
   AND s.transaction_type <=> g.transaction_type
   AND s.currency_code <=> g.currency_code
   AND s.transaction_id <=> g.transaction_id
WHERE COALESCE(s.total_gwp, 0) <> COALESCE(g.total_gwp, 0)
ORDER BY ABS(COALESCE(g.total_gwp, 0) - COALESCE(s.total_gwp, 0)) DESC, s.source_system, s.transaction_id,
         s.accounting_period, s.line_of_business, s.state, s.transaction_type;
