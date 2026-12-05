# Databricks notebook source
# MAGIC %sql
# MAGIC WITH stage_totals AS (
# MAGIC     SELECT
# MAGIC         batch_id,
# MAGIC         currency_code,
# MAGIC         source_system,
# MAGIC         state,
# MAGIC         data_stage,
# MAGIC         SUM(premium_amount) AS gwp,
# MAGIC         COUNT(DISTINCT transaction_id) AS transactions
# MAGIC     FROM insurance_genie.gold.vw_financial_reconciliation
# MAGIC     WHERE source_system = 'LEGACY_PAS'
# MAGIC       AND accounting_period IN (
# MAGIC           '2026-04', '2026-05', '2026-06'
# MAGIC       )
# MAGIC       AND data_stage IN ('SOURCE', 'GOLD')
# MAGIC     GROUP BY
# MAGIC         batch_id,
# MAGIC         currency_code,
# MAGIC         source_system,
# MAGIC         state,
# MAGIC         data_stage
# MAGIC )
# MAGIC SELECT
# MAGIC     batch_id,
# MAGIC     currency_code,
# MAGIC     source_system,
# MAGIC     state,
# MAGIC     SUM(CASE WHEN data_stage = 'SOURCE'
# MAGIC         THEN gwp ELSE 0 END) AS source_gwp,
# MAGIC     SUM(CASE WHEN data_stage = 'GOLD'
# MAGIC         THEN gwp ELSE 0 END) AS target_gwp,
# MAGIC     SUM(CASE WHEN data_stage = 'SOURCE'
# MAGIC         THEN transactions ELSE 0 END) AS source_transactions,
# MAGIC     SUM(CASE WHEN data_stage = 'GOLD'
# MAGIC         THEN transactions ELSE 0 END) AS target_transactions
# MAGIC FROM stage_totals
# MAGIC GROUP BY
# MAGIC     batch_id,
# MAGIC     currency_code,
# MAGIC     source_system,
# MAGIC     state
# MAGIC ORDER BY source_gwp DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN insurance_genie.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY insurance_genie.gold.fact_premium_transactions
# MAGIC LIMIT 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM insurance_genie.gold.fact_premium_transactions
# MAGIC WHERE transaction_id = 'TXN-00000001';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT transaction_id, source_system, 
# MAGIC        accounting_period, premium_amount
# MAGIC FROM insurance_genie.gold.fact_premium_transactions
# MAGIC WHERE transaction_id = 'TXN-00000001'
# MAGIC   AND source_system = 'GUIDEWIRE';

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE insurance_genie.gold.fact_premium_transactions
# MAGIC SET premium_amount = premium_amount + 5000.00
# MAGIC WHERE transaction_id = 'TXN-00000001'
# MAGIC   AND source_system = 'GUIDEWIRE';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT data_stage,
# MAGIC        transaction_id,
# MAGIC        source_system,
# MAGIC        accounting_period,
# MAGIC        premium_amount
# MAGIC FROM insurance_genie.gold.vw_financial_reconciliation
# MAGIC WHERE transaction_id = 'TXN-00000001'
# MAGIC   AND source_system = 'GUIDEWIRE'
# MAGIC ORDER BY CASE data_stage
# MAGIC     WHEN 'SOURCE'  THEN 1
# MAGIC     WHEN 'LANDING' THEN 2
# MAGIC     WHEN 'BRONZE'  THEN 3
# MAGIC     WHEN 'SILVER'  THEN 4
# MAGIC     WHEN 'GOLD'    THEN 5
# MAGIC END;

# COMMAND ----------

# MAGIC %sql
# MAGIC RESTORE TABLE insurance_genie.gold.fact_premium_transactions
# MAGIC TO VERSION AS OF 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     reconciliation_path,
# MAGIC     batch_id,
# MAGIC     currency_code,
# MAGIC     SUM(source_gwp) AS source_gwp,
# MAGIC     SUM(target_gwp) AS target_gwp,
# MAGIC     SUM(net_gwp_variance) AS net_variance,
# MAGIC     SUM(absolute_gwp_variance) AS absolute_variance,
# MAGIC     SUM(exception_count) AS exceptions
# MAGIC FROM insurance_genie.gold.vw_financial_reconciliation_summary
# MAGIC WHERE reconciliation_path = 'SOURCE_TO_GOLD'
# MAGIC GROUP BY reconciliation_path, batch_id, currency_code;