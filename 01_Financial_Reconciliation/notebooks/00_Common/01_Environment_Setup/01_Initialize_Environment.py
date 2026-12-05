# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC # Enterprise Genie Intelligence Platform
# MAGIC ## 01 - Environment Initialization
# MAGIC
# MAGIC **Purpose:** Initialize and validate the shared
# MAGIC Databricks environment.
# MAGIC
# MAGIC **Supported Use Cases:**
# MAGIC 1. Financial and GWP Reconciliation
# MAGIC 2. Underwriting Profitability
# MAGIC 3. Enterprise Conversational AI Bot
# MAGIC
# MAGIC **Environment:** Databricks Free Edition
# MAGIC
# MAGIC **Data Classification:** Synthetic Insurance Data
# MAGIC
# MAGIC **Dependencies:** Unity Catalog and Serverless Compute
# MAGIC
# MAGIC **Design Principles:**
# MAGIC - Reproducible environment setup
# MAGIC - Governed data access
# MAGIC - Separation of business domains
# MAGIC - No hardcoded credentials
# MAGIC - No paid Azure resources

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     current_user() AS execution_user,
# MAGIC     current_catalog() AS active_catalog,
# MAGIC     current_schema() AS active_schema,
# MAGIC     current_timestamp() AS execution_timestamp,
# MAGIC     'Environment validation successful' AS status;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS insurance_genie
# MAGIC COMMENT 'Enterprise insurance conversational intelligence platform supporting financial reconciliation, underwriting profitability and Genie AI integration';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_genie.bronze
# MAGIC COMMENT 'Raw source-aligned insurance transactions';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_genie.silver
# MAGIC COMMENT 'Validated and standardized insurance data';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_genie.gold
# MAGIC COMMENT 'Governed business data products for Genie analytics';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_genie.audit
# MAGIC COMMENT 'Financial reconciliation exceptions and operational audit records';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN insurance_genie;

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG insurance_genie;
# MAGIC USE SCHEMA bronze;
# MAGIC
# MAGIC SELECT
# MAGIC     current_catalog() AS active_catalog,
# MAGIC     current_schema() AS active_schema;