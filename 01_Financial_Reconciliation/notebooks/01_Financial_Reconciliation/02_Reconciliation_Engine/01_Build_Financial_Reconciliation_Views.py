# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC # Use Case 1 - Financial Reconciliation
# MAGIC ## Build Enterprise Financial Reconciliation Views
# MAGIC
# MAGIC ### Objective
# MAGIC
# MAGIC Build governed financial reconciliation views that enable
# MAGIC Finance stakeholders to compare premium transactions and
# MAGIC Gross Written Premium (GWP) across multiple data stages.
# MAGIC
# MAGIC ### Supported Financial Stages
# MAGIC
# MAGIC - Source system snapshot
# MAGIC - Landing files
# MAGIC - Bronze Delta table
# MAGIC - Silver Delta table
# MAGIC - Gold financial transaction fact
# MAGIC
# MAGIC ### Business Capabilities
# MAGIC
# MAGIC - Source-to-Landing reconciliation
# MAGIC - Landing-to-Bronze reconciliation
# MAGIC - Bronze-to-Silver reconciliation
# MAGIC - Landing-to-Silver reconciliation
# MAGIC - Silver-to-Gold reconciliation
# MAGIC - Source-to-Gold reconciliation
# MAGIC
# MAGIC ### Financial Investigation Capabilities
# MAGIC
# MAGIC - Missing financial transactions
# MAGIC - Unexpected financial transactions
# MAGIC - Duplicate financial transactions
# MAGIC - Premium amount discrepancies
# MAGIC - Incorrect cancellation signs
# MAGIC - Accounting period discrepancies
# MAGIC - Monthly GWP variances
# MAGIC - Source system and line-of-business variances
# MAGIC
# MAGIC ### Consumption Layer
# MAGIC
# MAGIC - Standard financial reconciliation dashboard
# MAGIC - Databricks Finance Reconciliation Genie
# MAGIC - Dynamic stakeholder-driven financial investigations
# MAGIC
# MAGIC ### Design Principles
# MAGIC
# MAGIC - Preserve the independent source financial baseline.
# MAGIC - Preserve transaction-level financial traceability.
# MAGIC - Use consistent financial business keys.
# MAGIC - Preserve decimal precision for financial amounts.
# MAGIC - Separate transaction and aggregation grain.
# MAGIC - Avoid modifying underlying financial transactions.
# MAGIC - Support deterministic controls and AI-driven analysis.
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC Official financial reconciliation controls must remain
# MAGIC deterministic, repeatable and auditable.
# MAGIC
# MAGIC Databricks Genie complements these controls by allowing
# MAGIC authorized stakeholders to investigate discrepancies
# MAGIC using natural language and dynamically generated SQL.
# MAGIC
# MAGIC Gold-to-General-Ledger reconciliation will require
# MAGIC a separate GL dataset.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Initialize Financial Reconciliation Configuration
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Define the centralized configuration required to build
# MAGIC financial reconciliation views across the Lakehouse.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC - Define the Unity Catalog and schema names.
# MAGIC - Define the independent source financial snapshot.
# MAGIC - Define the managed Landing volume.
# MAGIC - Define Bronze, Silver and Gold financial tables.
# MAGIC - Define the financial reconciliation output views.
# MAGIC - Define the financial transaction business keys.
# MAGIC - Define the common financial comparison columns.
# MAGIC - Define the supported financial stages.
# MAGIC - Define the previously validated financial baseline.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC A reusable configuration that supports consistent
# MAGIC financial reconciliation across all five data stages.
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC - Use fully qualified Unity Catalog object names.
# MAGIC - Externalize environment-specific configuration.
# MAGIC - Obtain expected financial totals from independent
# MAGIC   source financial controls.
# MAGIC - Use decimal arithmetic for financial calculations.
# MAGIC - Do not hardcode production financial control totals.
# MAGIC - Preserve the original source financial snapshot.

# COMMAND ----------

# 1. Initialize Financial Reconciliation Configuration

from pyspark.sql import functions as F
from pyspark.sql import types as T
from decimal import Decimal


# ------------------------------------------------
# A. Catalog and schema configuration
# ------------------------------------------------

CATALOG = "insurance_genie"

LANDING_SCHEMA = "landing"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"
AUDIT_SCHEMA = "audit"


# ------------------------------------------------
# B. Independent source financial controls
# ------------------------------------------------

SOURCE_TABLE = (
    f"{CATALOG}.{AUDIT_SCHEMA}.source_premium_snapshot"
)

CONTROL_TABLE = (
    f"{CATALOG}.{AUDIT_SCHEMA}.source_financial_control"
)


# ------------------------------------------------
# C. Landing configuration
# ------------------------------------------------

LANDING_VOLUME = "premium_files"

LANDING_PATH = (
    f"/Volumes/{CATALOG}/"
    f"{LANDING_SCHEMA}/{LANDING_VOLUME}"
)

LANDING_VIEW = (
    f"{CATALOG}.{LANDING_SCHEMA}."
    "vw_premium_transactions"
)


# ------------------------------------------------
# D. Bronze and Silver financial tables
# ------------------------------------------------

BRONZE_TABLE = (
    f"{CATALOG}.{BRONZE_SCHEMA}.premium_transactions"
)

SILVER_TABLE = (
    f"{CATALOG}.{SILVER_SCHEMA}.premium_transactions"
)

QUARANTINE_TABLE = (
    f"{CATALOG}.{SILVER_SCHEMA}."
    "premium_transactions_quarantine"
)


# ------------------------------------------------
# E. Gold financial data products
# ------------------------------------------------

GOLD_FACT_TABLE = (
    f"{CATALOG}.{GOLD_SCHEMA}."
    "fact_premium_transactions"
)

GOLD_AGG_TABLE = (
    f"{CATALOG}.{GOLD_SCHEMA}.agg_monthly_gwp"
)


# ------------------------------------------------
# F. Financial reconciliation output views
# ------------------------------------------------

RECON_DETAIL_VIEW = (
    f"{CATALOG}.{GOLD_SCHEMA}."
    "vw_financial_reconciliation"
)

RECON_SUMMARY_VIEW = (
    f"{CATALOG}.{GOLD_SCHEMA}."
    "vw_financial_reconciliation_summary"
)


# ------------------------------------------------
# G. Financial batch configuration
# ------------------------------------------------

BATCH_ID = "FIN_BATCH_20260630_001"

CURRENCY_CODE = "USD"

SOURCE_SYSTEMS = [
    "GUIDEWIRE",
    "LEGACY_PAS"
]

DATA_STAGES = [
    "SOURCE",
    "LANDING",
    "BRONZE",
    "SILVER",
    "GOLD"
]

TRANSACTION_TYPES = [
    "NEW_BUSINESS",
    "RENEWAL",
    "ENDORSEMENT",
    "CANCELLATION"
]


# ------------------------------------------------
# H. Financial business transaction keys
# ------------------------------------------------

TRANSACTION_KEYS = [
    "source_system",
    "transaction_id"
]


# ------------------------------------------------
# I. Common financial comparison columns
# ------------------------------------------------

FINANCIAL_COLUMNS = [
    "transaction_id",
    "policy_id",
    "source_system",
    "line_of_business",
    "state",
    "transaction_type",
    "transaction_date",
    "accounting_date",
    "accounting_period",
    "premium_amount",
    "currency_code",
    "batch_id"
]


# ------------------------------------------------
# J. Financial aggregation dimensions
# ------------------------------------------------

AGGREGATION_DIMENSIONS = [
    "batch_id",
    "accounting_period",
    "source_system",
    "line_of_business",
    "state",
    "transaction_type",
    "currency_code"
]


# ------------------------------------------------
# K. Previously validated lab baseline
# ------------------------------------------------

EXPECTED_RECORDS = 10000

EXPECTED_TRANSACTIONS = 10000

EXPECTED_POLICIES = 4000

EXPECTED_GWP = Decimal("92497348.23")

EXPECTED_FILES = 12

EXPECTED_AGG_GROUPS = 479

PREMIUM_DATA_TYPE = "decimal(18,2)"


# ------------------------------------------------
# L. Display reconciliation configuration
# ------------------------------------------------

print("==========================================")
print("FINANCIAL RECONCILIATION CONFIGURATION")
print("==========================================")

print("Catalog          :", CATALOG)
print("Source table     :", SOURCE_TABLE)
print("Control table    :", CONTROL_TABLE)
print("Landing path     :", LANDING_PATH)
print("Landing view     :", LANDING_VIEW)
print("Bronze table     :", BRONZE_TABLE)
print("Silver table     :", SILVER_TABLE)
print("Quarantine table :", QUARANTINE_TABLE)
print("Gold fact table  :", GOLD_FACT_TABLE)
print("Gold agg table   :", GOLD_AGG_TABLE)

print("------------------------------------------")

print("Detail view      :", RECON_DETAIL_VIEW)
print("Summary view     :", RECON_SUMMARY_VIEW)

print("------------------------------------------")

print("Batch ID         :", BATCH_ID)
print("Currency         :", CURRENCY_CODE)
print("Source systems   :", SOURCE_SYSTEMS)
print("Data stages      :", DATA_STAGES)
print("Transaction keys :", TRANSACTION_KEYS)

print("------------------------------------------")

print("Financial comparison columns:")

for column in FINANCIAL_COLUMNS:
    print("  -", column)

print("------------------------------------------")

print("Aggregation dimensions:")

for column in AGGREGATION_DIMENSIONS:
    print("  -", column)

print("------------------------------------------")

print("Expected records     :", EXPECTED_RECORDS)
print("Expected transactions:", EXPECTED_TRANSACTIONS)
print("Expected policies    :", EXPECTED_POLICIES)
print("Expected GWP         :", EXPECTED_GWP)
print("Expected files       :", EXPECTED_FILES)
print("Expected agg groups  :", EXPECTED_AGG_GROUPS)
print("Premium data type    :", PREMIUM_DATA_TYPE)

print("==========================================")
print("RECONCILIATION CONFIGURATION INITIALIZED")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 2. Create Queryable Landing Financial View
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Expose raw Landing financial transactions through a
# MAGIC persistent Unity Catalog SQL view to support financial
# MAGIC reconciliation and stakeholder-driven investigations.
# MAGIC
# MAGIC ### Input
# MAGIC
# MAGIC Unity Catalog managed volume:
# MAGIC
# MAGIC /Volumes/insurance_genie/landing/premium_files
# MAGIC
# MAGIC Source systems:
# MAGIC
# MAGIC - GUIDEWIRE
# MAGIC - LEGACY_PAS
# MAGIC
# MAGIC ### Output
# MAGIC
# MAGIC insurance_genie.landing.vw_premium_transactions
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC - Validate the availability of Landing source files.
# MAGIC - Validate the independent source financial snapshot.
# MAGIC - Read Parquet files from both source systems.
# MAGIC - Select the common financial comparison columns.
# MAGIC - Preserve the original premium amounts and dates.
# MAGIC - Create a persistent SQL view using UNION ALL.
# MAGIC - Validate transaction counts and financial totals.
# MAGIC - Compare Landing data against the source snapshot.
# MAGIC - Validate source-to-Landing transaction-level equality.
# MAGIC
# MAGIC ### Business Rules
# MAGIC
# MAGIC - Preserve all original financial transactions.
# MAGIC - Do not remove duplicate transactions.
# MAGIC - Do not modify premium amounts.
# MAGIC - Do not correct accounting periods.
# MAGIC - Preserve decimal precision.
# MAGIC - Preserve source system and batch identification.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC A queryable Landing financial view containing:
# MAGIC
# MAGIC - 10,000 financial transactions
# MAGIC - 4,000 unique policies
# MAGIC - Two source systems
# MAGIC - Total GWP of 92,497,348.23 USD
# MAGIC - Zero source-to-Landing discrepancies
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC Landing data must remain immutable and replayable.
# MAGIC
# MAGIC A persistent SQL view provides logical access without
# MAGIC physically duplicating the original Parquet files.
# MAGIC
# MAGIC UNION ALL preserves duplicate records so that financial
# MAGIC reconciliation can detect them.
# MAGIC
# MAGIC For large production environments, consider a governed
# MAGIC Delta representation when repeated file scans become
# MAGIC expensive or direct file-backed views are unsupported.
# MAGIC
# MAGIC Access to Landing financial data must be governed
# MAGIC through appropriate Unity Catalog permissions.

# COMMAND ----------

# 2. Create Queryable Landing Financial View


# ------------------------------------------------
# A. Validate independent source snapshot
# ------------------------------------------------

assert spark.catalog.tableExists(SOURCE_TABLE), \
    "Independent source snapshot not available"

assert spark.catalog.tableExists(CONTROL_TABLE), \
    "Independent financial control not available"

print("PASS | Independent source snapshot available")
print("PASS | Independent financial control available")


# ------------------------------------------------
# B. Validate Landing source files
# ------------------------------------------------

landing_file_count = 0

for source_system in SOURCE_SYSTEMS:

    source_path = (
        f"{LANDING_PATH}/"
        f"{source_system}/{BATCH_ID}"
    )

    parquet_files = [

        file

        for file in dbutils.fs.ls(source_path)

        if file.name.endswith(".parquet")
    ]

    assert len(parquet_files) > 0, \
        f"No Parquet files found: {source_system}"

    landing_file_count += len(parquet_files)

    print(
        f"PASS | {source_system}: "
        f"{len(parquet_files)} Parquet files"
    )

assert landing_file_count == EXPECTED_FILES, \
    "Unexpected Landing file count"

print("PASS | Total Landing files:", landing_file_count)


# ------------------------------------------------
# C. Construct common financial column selection
# ------------------------------------------------

financial_column_sql = ",\n        ".join(

    [f"`{column}`" for column in FINANCIAL_COLUMNS]
)

print("PASS | Common financial columns configured")


# ------------------------------------------------
# D. Construct Landing SQL queries
# ------------------------------------------------

landing_queries = []

for source_system in SOURCE_SYSTEMS:

    source_path = (
        f"{LANDING_PATH}/"
        f"{source_system}/{BATCH_ID}"
    )

    source_query = f"""

        SELECT
            {financial_column_sql}

        FROM parquet.`{source_path}`

    """

    landing_queries.append(source_query)


# ------------------------------------------------
# E. Combine source systems using UNION ALL
# ------------------------------------------------

landing_union_sql = "\nUNION ALL\n".join(
    landing_queries
)

print("==========================================")
print("LANDING VIEW SQL")
print("==========================================")

print(landing_union_sql)


# ------------------------------------------------
# F. Create persistent Unity Catalog SQL view
# ------------------------------------------------

spark.sql(f"""

    CREATE OR REPLACE VIEW {LANDING_VIEW}

    COMMENT 'Original Landing premium transactions
    supporting enterprise financial reconciliation'

    AS

    {landing_union_sql}

""")

print("PASS | Persistent Landing view created")


# ------------------------------------------------
# G. Read the persistent Landing view
# ------------------------------------------------

df_landing_view = spark.table(
    LANDING_VIEW
)

assert set(FINANCIAL_COLUMNS) == (
    set(df_landing_view.columns)
), "Landing view column mismatch"

assert (
    df_landing_view.schema["premium_amount"]
    .dataType.simpleString()
    == PREMIUM_DATA_TYPE
), "Invalid Landing premium data type"

print("PASS | Persistent Landing view readable")
print("PASS | Financial columns preserved")
print("PASS | Premium data type preserved")


# ------------------------------------------------
# H. Calculate Landing financial metrics
# ------------------------------------------------

df_landing_metrics = (

    df_landing_view

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(*TRANSACTION_KEYS)
        .alias("unique_transactions"),

        F.countDistinct("policy_id")
        .alias("unique_policies"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )
)

landing_metrics = df_landing_metrics.first()

display(df_landing_metrics)


# ------------------------------------------------
# I. Read independent source financial snapshot
# ------------------------------------------------

df_source_snapshot = (

    spark.table(SOURCE_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)

    .select(*FINANCIAL_COLUMNS)
)

source_metrics = (

    df_source_snapshot

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(*TRANSACTION_KEYS)
        .alias("unique_transactions"),

        F.countDistinct("policy_id")
        .alias("unique_policies"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )

    .first()
)


# ------------------------------------------------
# J. Validate independent financial totals
# ------------------------------------------------

for metric in [

    "total_records",
    "unique_transactions",
    "unique_policies",
    "total_gwp"
]:

    assert landing_metrics[metric] == (
        source_metrics[metric]
    ), f"Source-to-Landing mismatch: {metric}"

    print(f"PASS | {metric}: {landing_metrics[metric]}")


# ------------------------------------------------
# K. Perform transaction-level reconciliation
# ------------------------------------------------

df_source_comparison = (

    df_source_snapshot

    .select(*FINANCIAL_COLUMNS)
)

df_landing_comparison = (

    df_landing_view

    .select(*FINANCIAL_COLUMNS)
)

source_minus_landing = (

    df_source_comparison

    .exceptAll(df_landing_comparison)

    .count()
)

landing_minus_source = (

    df_landing_comparison

    .exceptAll(df_source_comparison)

    .count()
)

assert source_minus_landing == 0, \
    "Source transactions missing or changed in Landing"

assert landing_minus_source == 0, \
    "Unexpected or changed Landing transactions"

print("PASS | Transaction-level financial equality")


# ------------------------------------------------
# L. Display source-system financial breakdown
# ------------------------------------------------

df_landing_source_summary = (

    df_landing_view

    .groupBy("source_system")

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(*TRANSACTION_KEYS)
        .alias("unique_transactions"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )

    .orderBy("source_system")
)

display(df_landing_source_summary)


# ------------------------------------------------
# M. Calculate financial variances
# ------------------------------------------------

record_variance = (

    landing_metrics["total_records"]

    - source_metrics["total_records"]
)

gwp_variance = (

    landing_metrics["total_gwp"]

    - source_metrics["total_gwp"]
)


# ------------------------------------------------
# N. Display final validation summary
# ------------------------------------------------

print("==========================================")
print("LANDING FINANCIAL VIEW SUMMARY")
print("==========================================")

print("Landing view      :", LANDING_VIEW)
print("Source files      :", landing_file_count)
print("Financial columns :", len(FINANCIAL_COLUMNS))

print("------------------------------------------")

print(
    "Landing records   :",
    landing_metrics["total_records"]
)

print(
    "Unique transactions:",
    landing_metrics["unique_transactions"]
)

print(
    "Unique policies   :",
    landing_metrics["unique_policies"]
)

print(
    "Source GWP        :",
    source_metrics["total_gwp"]
)

print(
    "Landing GWP       :",
    landing_metrics["total_gwp"]
)

print("------------------------------------------")

print("Record variance   :", record_variance)
print("GWP variance      :", gwp_variance)
print("Source minus Landing:", source_minus_landing)
print("Landing minus Source:", landing_minus_source)

print("==========================================")
print("LANDING FINANCIAL VIEW VALIDATION: PASS")
print("Landing data is available for reconciliation")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 3. Build Unified Financial Reconciliation View
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Create a single governed financial reconciliation view
# MAGIC that provides transaction-level visibility across
# MAGIC Source, Landing, Bronze, Silver and Gold.
# MAGIC
# MAGIC ### Input Objects
# MAGIC
# MAGIC - insurance_genie.audit.source_premium_snapshot
# MAGIC - insurance_genie.landing.vw_premium_transactions
# MAGIC - insurance_genie.bronze.premium_transactions
# MAGIC - insurance_genie.silver.premium_transactions
# MAGIC - insurance_genie.gold.fact_premium_transactions
# MAGIC
# MAGIC ### Output Object
# MAGIC
# MAGIC insurance_genie.gold.vw_financial_reconciliation
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC - Validate the availability of all five financial stages.
# MAGIC - Validate the required financial comparison columns.
# MAGIC - Validate financial data types across all stages.
# MAGIC - Select the common financial transaction columns.
# MAGIC - Add a data_stage identifier to each dataset.
# MAGIC - Combine all five stages using UNION ALL.
# MAGIC - Create a persistent Unity Catalog SQL view.
# MAGIC - Validate record counts and financial totals by stage.
# MAGIC - Compare each stage against the independent source.
# MAGIC - Validate transaction-level financial equality.
# MAGIC
# MAGIC ### Business Rules
# MAGIC
# MAGIC - Preserve original financial amounts and dates.
# MAGIC - Preserve duplicate financial transactions.
# MAGIC - Do not automatically correct financial discrepancies.
# MAGIC - Use source_system and transaction_id as business keys.
# MAGIC - Use data_stage to identify the financial processing stage.
# MAGIC - Preserve batch and currency identification.
# MAGIC
# MAGIC ### Supported Reconciliation Paths
# MAGIC
# MAGIC - Source to Landing
# MAGIC - Landing to Bronze
# MAGIC - Bronze to Silver
# MAGIC - Landing to Silver
# MAGIC - Silver to Gold
# MAGIC - Source to Gold
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC - Five queryable financial stages
# MAGIC - 50,000 transaction-stage records
# MAGIC - 13 financial reconciliation columns
# MAGIC - 10,000 transactions per stage
# MAGIC - GWP of 92,497,348.23 USD per stage
# MAGIC - Zero financial discrepancies in the clean baseline
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC The unified view represents the same business
# MAGIC transactions at different processing stages.
# MAGIC
# MAGIC Financial amounts must not be summed across all
# MAGIC stages without filtering or grouping by data_stage.
# MAGIC
# MAGIC UNION ALL preserves duplicate occurrences required
# MAGIC for financial reconciliation.
# MAGIC
# MAGIC The view supports dynamic SQL investigations without
# MAGIC requiring predefined queries for every stage combination.
# MAGIC
# MAGIC Official financial controls remain deterministic
# MAGIC and independent of AI-generated SQL.
# MAGIC
# MAGIC The current implementation is scoped to one
# MAGIC financial batch for reproducibility.

# COMMAND ----------

# 3. Build Unified Financial Reconciliation View


# ------------------------------------------------
# A. Configure financial stage objects
# ------------------------------------------------

STAGE_OBJECTS = {

    "SOURCE": SOURCE_TABLE,

    "LANDING": LANDING_VIEW,

    "BRONZE": BRONZE_TABLE,

    "SILVER": SILVER_TABLE,

    "GOLD": GOLD_FACT_TABLE
}

assert list(STAGE_OBJECTS.keys()) == DATA_STAGES, \
    "Unexpected financial stage configuration"

print("==========================================")
print("FINANCIAL STAGE CONFIGURATION")
print("==========================================")

for stage, object_name in STAGE_OBJECTS.items():

    print(f"{stage:10} : {object_name}")


# ------------------------------------------------
# B. Validate financial stage availability
# ------------------------------------------------

for stage, object_name in STAGE_OBJECTS.items():

    assert spark.catalog.tableExists(object_name), \
        f"Financial stage unavailable: {stage}"

    print(f"PASS | {stage} object available")


# ------------------------------------------------
# C. Establish reference financial schema
# ------------------------------------------------

reference_schema = {

    field.name: field.dataType.simpleString()

    for field in (
        spark.table(SOURCE_TABLE)
        .select(*FINANCIAL_COLUMNS)
        .schema.fields
    )
}

print("PASS | Independent financial schema established")


# ------------------------------------------------
# D. Validate common columns and data types
# ------------------------------------------------

for stage, object_name in STAGE_OBJECTS.items():

    df_stage = spark.table(object_name)

    missing_columns = (

        set(FINANCIAL_COLUMNS)

        - set(df_stage.columns)
    )

    assert not missing_columns, \
        f"{stage} missing columns: {missing_columns}"

    stage_schema = {

        field.name: field.dataType.simpleString()

        for field in (
            df_stage
            .select(*FINANCIAL_COLUMNS)
            .schema.fields
        )
    }

    assert stage_schema == reference_schema, \
        f"Financial schema mismatch: {stage}"

    assert (
        stage_schema["premium_amount"]
        == PREMIUM_DATA_TYPE
    ), f"Invalid premium data type: {stage}"

    print(f"PASS | {stage} financial schema")


# ------------------------------------------------
# E. Construct common financial SQL projection
# ------------------------------------------------

financial_column_sql = ",\n        ".join(

    [f"`{column}`" for column in FINANCIAL_COLUMNS]
)

print("PASS | Common financial projection configured")


# ------------------------------------------------
# F. Generate SQL for each financial stage
# ------------------------------------------------

stage_queries = []

for stage, object_name in STAGE_OBJECTS.items():

    stage_query = f"""

        SELECT

            '{stage}' AS data_stage,

            {financial_column_sql}

        FROM {object_name}

        WHERE batch_id = '{BATCH_ID}'

    """

    stage_queries.append(stage_query)

    print(f"PASS | {stage} SQL projection generated")


# ------------------------------------------------
# G. Combine financial stages
# ------------------------------------------------

unified_reconciliation_sql = (

    "\nUNION ALL\n".join(stage_queries)
)

print("==========================================")
print("UNIFIED FINANCIAL RECONCILIATION SQL")
print("==========================================")

print(unified_reconciliation_sql)


# ------------------------------------------------
# H. Create persistent reconciliation view
# ------------------------------------------------

spark.sql(f"""

    CREATE OR REPLACE VIEW {RECON_DETAIL_VIEW}

    COMMENT 'Transaction-level financial reconciliation
    across Source, Landing, Bronze, Silver and Gold.
    Always filter or group by data_stage when calculating
    financial totals to avoid double counting.'

    AS

    {unified_reconciliation_sql}

""")

print("PASS | Unified financial reconciliation view created")


# ------------------------------------------------
# I. Read and validate persistent view
# ------------------------------------------------

df_recon_detail = spark.table(
    RECON_DETAIL_VIEW
)

expected_columns = [

    "data_stage",

    *FINANCIAL_COLUMNS
]

assert df_recon_detail.columns == expected_columns, \
    "Unexpected reconciliation view columns"

assert (
    df_recon_detail.schema["premium_amount"]
    .dataType.simpleString()
    == PREMIUM_DATA_TYPE
), "Invalid reconciliation premium data type"

print("PASS | Persistent reconciliation view readable")
print("PASS | Reconciliation columns:", len(expected_columns))
print("PASS | Financial decimal precision preserved")


# ------------------------------------------------
# J. Calculate financial metrics by stage
# ------------------------------------------------

df_stage_metrics = (

    df_recon_detail

    .groupBy("data_stage")

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(*TRANSACTION_KEYS)
        .alias("unique_transactions"),

        F.countDistinct("policy_id")
        .alias("unique_policies"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )
)

stage_order = (

    F.when(F.col("data_stage") == "SOURCE", 1)

    .when(F.col("data_stage") == "LANDING", 2)

    .when(F.col("data_stage") == "BRONZE", 3)

    .when(F.col("data_stage") == "SILVER", 4)

    .when(F.col("data_stage") == "GOLD", 5)
)

df_stage_metrics = (

    df_stage_metrics

    .orderBy(stage_order)
)

display(df_stage_metrics)


# ------------------------------------------------
# K. Read independent source financial baseline
# ------------------------------------------------

df_recon_source = (

    spark.table(SOURCE_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)

    .select(*FINANCIAL_COLUMNS)
)

source_baseline = (

    df_recon_source

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(*TRANSACTION_KEYS)
        .alias("unique_transactions"),

        F.countDistinct("policy_id")
        .alias("unique_policies"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )

    .first()
)

assert source_baseline["total_records"] == EXPECTED_RECORDS

assert source_baseline["unique_transactions"] == (
    EXPECTED_TRANSACTIONS
)

assert source_baseline["unique_policies"] == (
    EXPECTED_POLICIES
)

assert source_baseline["total_gwp"] == EXPECTED_GWP

print("PASS | Independent source baseline verified")


# ------------------------------------------------
# L. Validate financial totals across all stages
# ------------------------------------------------

stage_metrics = df_stage_metrics.collect()

actual_stages = {

    row["data_stage"]

    for row in stage_metrics
}

assert actual_stages == set(DATA_STAGES), \
    "Missing or unexpected financial stages"

for row in stage_metrics:

    stage = row["data_stage"]

    for metric in [

        "total_records",

        "unique_transactions",

        "unique_policies",

        "total_gwp"
    ]:

        assert row[metric] == source_baseline[metric], \
            f"{stage} financial mismatch: {metric}"

    print(f"PASS | {stage} independent financial totals")


# ------------------------------------------------
# M. Validate transaction-level equality
# ------------------------------------------------

reconciliation_results = []

for stage in DATA_STAGES:

    df_current_stage = (

        df_recon_detail

        .filter(F.col("data_stage") == stage)

        .select(*FINANCIAL_COLUMNS)
    )

    source_minus_stage = (

        df_recon_source

        .exceptAll(df_current_stage)

        .count()
    )

    stage_minus_source = (

        df_current_stage

        .exceptAll(df_recon_source)

        .count()
    )

    reconciliation_results.append(

        (

            stage,

            source_minus_stage,

            stage_minus_source,

            "PASS" if (

                source_minus_stage == 0

                and stage_minus_source == 0

            ) else "FAIL"
        )
    )


df_stage_reconciliation = spark.createDataFrame(

    reconciliation_results,

    """
    data_stage STRING,
    source_minus_stage LONG,
    stage_minus_source LONG,
    reconciliation_status STRING
    """
)

display(

    df_stage_reconciliation.orderBy(stage_order)
)

failed_stages = (

    df_stage_reconciliation

    .filter(
        F.col("reconciliation_status") == "FAIL"
    )

    .count()
)

assert failed_stages == 0, \
    "Transaction-level financial reconciliation failed"

print("PASS | All financial stages reconciled")


# ------------------------------------------------
# N. Validate total transaction-stage records
# ------------------------------------------------

total_stage_records = sum(

    row["total_records"]

    for row in stage_metrics
)

expected_stage_records = (

    EXPECTED_RECORDS * len(DATA_STAGES)
)

assert total_stage_records == expected_stage_records, \
    "Unexpected transaction-stage record count"

print("PASS | Total transaction-stage records")


# ------------------------------------------------
# O. Display final validation summary
# ------------------------------------------------

print("==========================================")
print("UNIFIED FINANCIAL RECONCILIATION SUMMARY")
print("==========================================")

print("Reconciliation view :", RECON_DETAIL_VIEW)
print("Batch ID            :", BATCH_ID)
print("Financial stages    :", len(actual_stages))
print("View columns        :", len(df_recon_detail.columns))

print("------------------------------------------")

print("Records per stage   :", EXPECTED_RECORDS)
print("Transaction-stage records:", total_stage_records)
print("Unique policies per stage:", EXPECTED_POLICIES)
print("GWP per stage       :", EXPECTED_GWP)

print("------------------------------------------")

print("Failed stages       :", failed_stages)
print("Premium data type   :", PREMIUM_DATA_TYPE)

print("==========================================")
print("UNIFIED FINANCIAL RECONCILIATION VIEW: PASS")
print("All five financial stages are queryable")
print("Clean financial baseline verified")
print("Ready for reconciliation summary creation")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 4. Build Financial Reconciliation Summary
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Create a governed financial reconciliation summary
# MAGIC to support standard financial reporting, dashboard
# MAGIC monitoring and Genie-based discrepancy investigation.
# MAGIC
# MAGIC ### Input Object
# MAGIC
# MAGIC insurance_genie.gold.vw_financial_reconciliation
# MAGIC
# MAGIC ### Output Object
# MAGIC
# MAGIC insurance_genie.gold.vw_financial_reconciliation_summary
# MAGIC
# MAGIC ### Supported Reconciliation Paths
# MAGIC
# MAGIC - Source to Landing
# MAGIC - Landing to Bronze
# MAGIC - Bronze to Silver
# MAGIC - Landing to Silver
# MAGIC - Silver to Gold
# MAGIC - Source to Gold
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC - Define the supported financial reconciliation paths.
# MAGIC - Aggregate transactions at a common comparison grain.
# MAGIC - Preserve transaction occurrence counts.
# MAGIC - Compare source and target using FULL OUTER JOIN.
# MAGIC - Identify missing and unexpected transactions.
# MAGIC - Identify duplicate occurrence differences.
# MAGIC - Calculate transaction-level premium variances.
# MAGIC - Aggregate reconciliation results for financial reporting.
# MAGIC - Assign deterministic reconciliation status.
# MAGIC - Create a persistent Unity Catalog SQL view.
# MAGIC - Validate the clean financial baseline.
# MAGIC
# MAGIC ### Financial Reporting Dimensions
# MAGIC
# MAGIC - Reconciliation path
# MAGIC - Financial batch
# MAGIC - Accounting period
# MAGIC - Source system
# MAGIC - Line of business
# MAGIC - State
# MAGIC - Transaction type
# MAGIC - Currency code
# MAGIC
# MAGIC ### Business Rules
# MAGIC
# MAGIC - Financial variance equals target minus source.
# MAGIC - Financial calculations preserve decimal precision.
# MAGIC - Missing and unexpected transactions must remain visible.
# MAGIC - Equal aggregate GWP does not guarantee reconciliation.
# MAGIC - Absolute variance identifies offsetting premium differences.
# MAGIC - Duplicate transaction occurrences must be accounted for.
# MAGIC - Any detected comparison exception produces FAIL status.
# MAGIC - Financial discrepancies must not be automatically corrected.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC - Six financial reconciliation paths
# MAGIC - 479 financial reporting groups per path
# MAGIC - 2,874 reconciliation summary records
# MAGIC - 10,000 source records per path
# MAGIC - 10,000 target records per path
# MAGIC - Zero record variance
# MAGIC - Zero financial variance
# MAGIC - Zero reconciliation exceptions
# MAGIC - All reconciliation groups PASS
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC The summary view provides deterministic financial
# MAGIC reconciliation calculations independent of Genie.
# MAGIC
# MAGIC The summary must continue reporting discrepancies
# MAGIC when financial defects are introduced.
# MAGIC
# MAGIC Clean baseline assertions are executed separately
# MAGIC from the persistent view definition.
# MAGIC
# MAGIC The reporting dimensions and transaction business keys
# MAGIC form the comparison grain.
# MAGIC
# MAGIC Accounting period or other reporting dimension changes
# MAGIC may appear as missing and unexpected comparison keys
# MAGIC in different financial groups.
# MAGIC
# MAGIC Exception counts represent affected comparison keys,
# MAGIC not globally distinct affected business transactions.
# MAGIC
# MAGIC Financial amounts must not be summed across multiple
# MAGIC reconciliation paths or currencies without appropriate
# MAGIC business interpretation.
# MAGIC
# MAGIC Gold-to-GL reconciliation will be introduced after
# MAGIC an independent GL dataset becomes available.

# COMMAND ----------

# 4. Build Financial Reconciliation Summary

from decimal import Decimal


# ------------------------------------------------
# A. Configure reconciliation objects
# ------------------------------------------------

RECON_DETAIL_VIEW = (
    "insurance_genie.gold.vw_financial_reconciliation"
)

RECON_SUMMARY_VIEW = (
    "insurance_genie.gold.vw_financial_reconciliation_summary"
)

RECONCILIATION_PATHS = [

    ("SOURCE_TO_LANDING", "SOURCE", "LANDING"),

    ("LANDING_TO_BRONZE", "LANDING", "BRONZE"),

    ("BRONZE_TO_SILVER", "BRONZE", "SILVER"),

    ("LANDING_TO_SILVER", "LANDING", "SILVER"),

    ("SILVER_TO_GOLD", "SILVER", "GOLD"),

    ("SOURCE_TO_GOLD", "SOURCE", "GOLD")
]

print("==========================================")
print("FINANCIAL RECONCILIATION PATHS")
print("==========================================")

for path, source, target in RECONCILIATION_PATHS:

    print(f"{path:22} : {source} -> {target}")


# ------------------------------------------------
# B. Validate reconciliation input
# ------------------------------------------------

assert spark.catalog.tableExists(
    RECON_DETAIL_VIEW
), "Unified reconciliation view unavailable"

df_recon_input = spark.table(
    RECON_DETAIL_VIEW
)

required_columns = set(

    AGGREGATION_DIMENSIONS

    + TRANSACTION_KEYS

    + ["data_stage", "premium_amount"]
)

missing_columns = (

    required_columns

    - set(df_recon_input.columns)
)

assert not missing_columns, \
    f"Missing financial columns: {missing_columns}"

print("PASS | Unified reconciliation view available")
print("PASS | Required financial columns available")


# ------------------------------------------------
# C. Configure transaction comparison grain
# ------------------------------------------------

comparison_keys = list(

    dict.fromkeys(

        AGGREGATION_DIMENSIONS

        + TRANSACTION_KEYS
    )
)

comparison_key_sql = ", ".join(

    [f"`{column}`" for column in comparison_keys]
)

reporting_dimension_sql = ", ".join(

    [
        f"`{column}`"

        for column in AGGREGATION_DIMENSIONS
    ]
)

print("==========================================")
print("TRANSACTION COMPARISON GRAIN")
print("==========================================")

for column in comparison_keys:

    print(" -", column)


# ------------------------------------------------
# D. Generate reconciliation path configuration
# ------------------------------------------------

path_values_sql = ",\n".join(

    [

        f"('{path}', '{source}', '{target}')"

        for path, source, target
        in RECONCILIATION_PATHS
    ]
)


# ------------------------------------------------
# E. Configure null-safe comparison conditions
# ------------------------------------------------

join_condition = " AND ".join(

    [

        f"s.`{column}` <=> t.`{column}`"

        for column in comparison_keys
    ]
)

output_dimension_sql = ",\n".join(

    [

        f"""
        COALESCE(
            s.`{column}`,
            t.`{column}`
        ) AS `{column}`
        """

        for column in AGGREGATION_DIMENSIONS
    ]
)

print("PASS | Null-safe comparison configured")


# ------------------------------------------------
# F. Construct financial reconciliation SQL
# ------------------------------------------------

reconciliation_summary_sql = f"""

WITH reconciliation_paths AS (

    SELECT *

    FROM VALUES

        {path_values_sql}

    AS paths(
        reconciliation_path,
        source_stage,
        target_stage
    )
),

stage_transactions AS (

    SELECT

        data_stage,

        {comparison_key_sql},

        COUNT(*) AS record_count,

        SUM(premium_amount) AS total_gwp,

        COUNT_IF(
            premium_amount IS NULL
        ) AS null_premium_count

    FROM {RECON_DETAIL_VIEW}

    GROUP BY

        data_stage,

        {comparison_key_sql}
),

source_transactions AS (

    SELECT

        p.reconciliation_path,

        p.source_stage,

        p.target_stage,

        d.*

    FROM reconciliation_paths p

    INNER JOIN stage_transactions d

        ON p.source_stage = d.data_stage
),

target_transactions AS (

    SELECT

        p.reconciliation_path,

        p.source_stage,

        p.target_stage,

        d.*

    FROM reconciliation_paths p

    INNER JOIN stage_transactions d

        ON p.target_stage = d.data_stage
),

transaction_comparison AS (

    SELECT

        COALESCE(
            s.reconciliation_path,
            t.reconciliation_path
        ) AS reconciliation_path,

        COALESCE(
            s.source_stage,
            t.source_stage
        ) AS source_stage,

        COALESCE(
            s.target_stage,
            t.target_stage
        ) AS target_stage,

        {output_dimension_sql},

        COALESCE(
            s.record_count, 0
        ) AS source_records,

        COALESCE(
            t.record_count, 0
        ) AS target_records,

        CASE

            WHEN s.record_count IS NOT NULL
            THEN 1 ELSE 0

        END AS source_transactions,

        CASE

            WHEN t.record_count IS NOT NULL
            THEN 1 ELSE 0

        END AS target_transactions,

        COALESCE(
            s.total_gwp, 0
        ) AS source_gwp,

        COALESCE(
            t.total_gwp, 0
        ) AS target_gwp,

        CASE

            WHEN s.record_count IS NOT NULL

             AND t.record_count IS NULL

            THEN 1 ELSE 0

        END AS missing_transactions,

        CASE

            WHEN s.record_count IS NULL

             AND t.record_count IS NOT NULL

            THEN 1 ELSE 0

        END AS unexpected_transactions,

        CASE

            WHEN COALESCE(s.record_count, 0) > 1

              OR COALESCE(t.record_count, 0) > 1

            THEN 1 ELSE 0

        END AS duplicate_key_count,

        CASE

            WHEN COALESCE(s.total_gwp, 0)

              <> COALESCE(t.total_gwp, 0)

            THEN 1 ELSE 0

        END AS premium_mismatch_count,

        CASE

            WHEN COALESCE(s.null_premium_count, 0) > 0

              OR COALESCE(t.null_premium_count, 0) > 0

            THEN 1 ELSE 0

        END AS null_premium_key_count,

        COALESCE(t.total_gwp, 0)

          - COALESCE(s.total_gwp, 0)

        AS transaction_gwp_variance,

        CASE

            WHEN s.record_count IS NULL

              OR t.record_count IS NULL

              OR s.record_count <> t.record_count

              OR s.record_count > 1

              OR t.record_count > 1

              OR COALESCE(s.total_gwp, 0)

                 <> COALESCE(t.total_gwp, 0)

              OR COALESCE(s.null_premium_count, 0) > 0

              OR COALESCE(t.null_premium_count, 0) > 0

            THEN 1 ELSE 0

        END AS exception_count

    FROM source_transactions s

    FULL OUTER JOIN target_transactions t

        ON s.reconciliation_path = t.reconciliation_path

        AND {join_condition}
),

financial_summary AS (

    SELECT

        reconciliation_path,

        source_stage,

        target_stage,

        {reporting_dimension_sql},

        SUM(source_records)
            AS source_records,

        SUM(target_records)
            AS target_records,

        SUM(target_records - source_records)
            AS record_variance,

        SUM(source_transactions)
            AS source_transactions,

        SUM(target_transactions)
            AS target_transactions,

        SUM(
            target_transactions - source_transactions
        ) AS transaction_variance,

        SUM(source_gwp)
            AS source_gwp,

        SUM(target_gwp)
            AS target_gwp,

        SUM(transaction_gwp_variance)
            AS net_gwp_variance,

        SUM(ABS(transaction_gwp_variance))
            AS absolute_gwp_variance,

        SUM(missing_transactions)
            AS missing_transactions,

        SUM(unexpected_transactions)
            AS unexpected_transactions,

        SUM(duplicate_key_count)
            AS duplicate_key_count,

        SUM(premium_mismatch_count)
            AS premium_mismatch_count,

        SUM(null_premium_key_count)
            AS null_premium_key_count,

        SUM(exception_count)
            AS exception_count

    FROM transaction_comparison

    GROUP BY

        reconciliation_path,

        source_stage,

        target_stage,

        {reporting_dimension_sql}
)

SELECT

    *,

    CASE

        WHEN exception_count = 0

         AND record_variance = 0

         AND transaction_variance = 0

         AND net_gwp_variance = 0

         AND absolute_gwp_variance = 0

        THEN 'PASS'

        ELSE 'FAIL'

    END AS reconciliation_status

FROM financial_summary

"""

print("PASS | Financial reconciliation SQL generated")


# ------------------------------------------------
# G. Create persistent reconciliation summary
# ------------------------------------------------

spark.sql(f"""

    CREATE OR REPLACE VIEW {RECON_SUMMARY_VIEW}

    COMMENT 'Deterministic financial reconciliation
    summary by processing path, batch, accounting period,
    source system, line of business, state, transaction
    type and currency. Do not combine financial totals
    across reconciliation paths.'

    AS

    {reconciliation_summary_sql}

""")

print("PASS | Financial reconciliation summary created")


# ------------------------------------------------
# H. Read persistent reconciliation summary
# ------------------------------------------------

df_recon_summary = spark.table(
    RECON_SUMMARY_VIEW
)

print("PASS | Persistent summary view readable")

display(

    df_recon_summary

    .orderBy(

        "reconciliation_path",

        "accounting_period",

        "source_system",

        "line_of_business",

        "state",

        "transaction_type"
    )

    .limit(20)
)


# ------------------------------------------------
# I. Calculate reconciliation results by path
# ------------------------------------------------

df_path_summary = (

    df_recon_summary

    .groupBy(

        "reconciliation_path",

        "source_stage",

        "target_stage"
    )

    .agg(

        F.count("*")
        .alias("reporting_groups"),

        F.sum("source_records")
        .alias("source_records"),

        F.sum("target_records")
        .alias("target_records"),

        F.sum("record_variance")
        .alias("record_variance"),

        F.sum("source_transactions")
        .alias("source_transactions"),

        F.sum("target_transactions")
        .alias("target_transactions"),

        F.sum("transaction_variance")
        .alias("transaction_variance"),

        F.sum("source_gwp")
        .alias("source_gwp"),

        F.sum("target_gwp")
        .alias("target_gwp"),

        F.sum("net_gwp_variance")
        .alias("net_gwp_variance"),

        F.sum("absolute_gwp_variance")
        .alias("absolute_gwp_variance"),

        F.sum("exception_count")
        .alias("exception_count"),

        F.sum(

            F.when(

                F.col("reconciliation_status") == "FAIL",

                1

            ).otherwise(0)

        ).alias("failed_groups")
    )

    .withColumn(

        "reconciliation_status",

        F.when(

            F.col("failed_groups") == 0,

            "PASS"

        ).otherwise("FAIL")
    )
)

display(

    df_path_summary

    .orderBy("reconciliation_path")
)


# ------------------------------------------------
# J. Validate clean financial baseline
# ------------------------------------------------

path_results = df_path_summary.collect()

assert len(path_results) == len(
    RECONCILIATION_PATHS
), "Unexpected reconciliation path count"

for row in path_results:

    path = row["reconciliation_path"]

    assert row["reporting_groups"] == (
        EXPECTED_AGG_GROUPS
    ), f"{path}: Reporting group mismatch"

    assert row["source_records"] == EXPECTED_RECORDS

    assert row["target_records"] == EXPECTED_RECORDS

    assert row["source_transactions"] == (
        EXPECTED_TRANSACTIONS
    )

    assert row["target_transactions"] == (
        EXPECTED_TRANSACTIONS
    )

    assert row["source_gwp"] == EXPECTED_GWP

    assert row["target_gwp"] == EXPECTED_GWP

    assert row["record_variance"] == 0

    assert row["transaction_variance"] == 0

    assert row["net_gwp_variance"] == Decimal("0.00")

    assert row["absolute_gwp_variance"] == Decimal("0.00")

    assert row["exception_count"] == 0

    assert row["failed_groups"] == 0

    assert row["reconciliation_status"] == "PASS"

    print(f"PASS | {path}")


# ------------------------------------------------
# K. Validate summary reporting grain
# ------------------------------------------------

summary_keys = [

    "reconciliation_path",

    *AGGREGATION_DIMENSIONS
]

duplicate_summary_keys = (

    df_recon_summary

    .groupBy(*summary_keys)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert duplicate_summary_keys == 0, \
    "Duplicate financial summary keys"

print("PASS | Financial summary reporting grain")


# ------------------------------------------------
# L. Calculate final validation metrics
# ------------------------------------------------

total_summary_records = sum(

    row["reporting_groups"]

    for row in path_results
)

expected_summary_records = (

    EXPECTED_AGG_GROUPS

    * len(RECONCILIATION_PATHS)
)

failed_paths = sum(

    1 for row in path_results

    if row["reconciliation_status"] == "FAIL"
)

total_failed_groups = sum(

    row["failed_groups"]

    for row in path_results
)

total_exceptions = sum(

    row["exception_count"]

    for row in path_results
)

assert total_summary_records == (
    expected_summary_records
)

assert failed_paths == 0

assert total_failed_groups == 0

assert total_exceptions == 0


# ------------------------------------------------
# M. Display final reconciliation summary
# ------------------------------------------------

print("==========================================")
print("FINANCIAL RECONCILIATION SUMMARY")
print("==========================================")

print("Summary view       :", RECON_SUMMARY_VIEW)

print("Batch ID           :", BATCH_ID)

print("Reconciliation paths:", len(path_results))

print("Groups per path    :", EXPECTED_AGG_GROUPS)

print("Summary records    :", total_summary_records)

print("------------------------------------------")

print("Source records per path:", EXPECTED_RECORDS)

print("Target records per path:", EXPECTED_RECORDS)

print("Source GWP per path    :", EXPECTED_GWP)

print("Target GWP per path    :", EXPECTED_GWP)

print("------------------------------------------")

print("Duplicate summary keys:", duplicate_summary_keys)

print("Failed paths          :", failed_paths)

print("Failed groups         :", total_failed_groups)

print("Total exceptions      :", total_exceptions)

print("==========================================")
print("FINANCIAL RECONCILIATION SUMMARY: PASS")
print("All six reconciliation paths validated")
print("Clean financial baseline verified")
print("Summary view ready for final validation")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 5. Final Financial Reconciliation View Validation
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Perform final independent validation of the persistent
# MAGIC financial reconciliation views before exposing them
# MAGIC to Finance stakeholders through dashboards and Genie.
# MAGIC
# MAGIC ### Input Objects
# MAGIC
# MAGIC - insurance_genie.audit.source_premium_snapshot
# MAGIC - insurance_genie.audit.source_financial_control
# MAGIC - insurance_genie.gold.vw_financial_reconciliation
# MAGIC - insurance_genie.gold.vw_financial_reconciliation_summary
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC - Verify persistent financial objects are available.
# MAGIC - Read the independent source financial baseline.
# MAGIC - Validate financial stage coverage.
# MAGIC - Validate transaction-level business key uniqueness.
# MAGIC - Compare each financial stage against the source.
# MAGIC - Detect missing, unexpected or modified records.
# MAGIC - Validate financial summary reporting grain.
# MAGIC - Validate all six reconciliation paths.
# MAGIC - Verify financial variance calculations.
# MAGIC - Verify reconciliation status consistency.
# MAGIC - Confirm readiness for dashboard and Genie configuration.
# MAGIC
# MAGIC ### Business Rules
# MAGIC
# MAGIC - Financial transaction keys consist of source_system
# MAGIC   and transaction_id.
# MAGIC - Financial amounts must preserve decimal precision.
# MAGIC - All financial stages must reconcile against the
# MAGIC   independent source baseline during clean baseline testing.
# MAGIC - Net financial variance equals target minus source.
# MAGIC - Absolute financial variance must not be negative.
# MAGIC - Any reconciliation exception must produce FAIL status.
# MAGIC - Financial totals must not be combined across
# MAGIC   different reconciliation paths or financial stages.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC - Five financial stages
# MAGIC - Six reconciliation paths
# MAGIC - 50,000 transaction-stage records
# MAGIC - 2,874 financial summary records
# MAGIC - 10,000 transactions per stage
# MAGIC - 4,000 unique policies per stage
# MAGIC - GWP of 92,497,348.23 USD per stage
# MAGIC - Zero duplicate business keys
# MAGIC - Zero transaction-level differences
# MAGIC - Zero financial reconciliation exceptions
# MAGIC - Zero unexplained financial variance
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC This validation establishes the clean financial baseline
# MAGIC before controlled financial defects are introduced.
# MAGIC
# MAGIC The reconciliation views must remain available and
# MAGIC continue reporting discrepancies after defects are introduced.
# MAGIC
# MAGIC These clean baseline assertions are test controls,
# MAGIC not permanent restrictions on the reconciliation views.
# MAGIC
# MAGIC In production, scheduled financial reconciliation results
# MAGIC should be persisted with execution identifiers, timestamps,
# MAGIC source versions and approval status.
# MAGIC
# MAGIC Dashboard and Genie readiness at this stage refers to
# MAGIC data readiness. SQL warehouse access, dashboard execution
# MAGIC and Genie-generated SQL still require separate validation.

# COMMAND ----------

# 5. Final Financial Reconciliation View Validation

from pyspark.sql import functions as F
from decimal import Decimal


# ------------------------------------------------
# A. Define persistent financial objects
# ------------------------------------------------

SOURCE_TABLE = (
    "insurance_genie.audit.source_premium_snapshot"
)

CONTROL_TABLE = (
    "insurance_genie.audit.source_financial_control"
)

RECON_DETAIL_VIEW = (
    "insurance_genie.gold.vw_financial_reconciliation"
)

RECON_SUMMARY_VIEW = (
    "insurance_genie.gold.vw_financial_reconciliation_summary"
)

EXPECTED_STAGES = [

    "SOURCE",
    "LANDING",
    "BRONZE",
    "SILVER",
    "GOLD"
]

ZERO = Decimal("0.00")

print("==========================================")
print("FINAL FINANCIAL RECONCILIATION VALIDATION")
print("==========================================")


# ------------------------------------------------
# B. Validate persistent object availability
# ------------------------------------------------

required_objects = [

    SOURCE_TABLE,

    CONTROL_TABLE,

    RECON_DETAIL_VIEW,

    RECON_SUMMARY_VIEW
]

for object_name in required_objects:

    assert spark.catalog.tableExists(
        object_name
    ), f"Missing financial object: {object_name}"

    print(f"PASS | Object available: {object_name}")


# ------------------------------------------------
# C. Read persistent financial data
# ------------------------------------------------

df_final_source = (

    spark.table(SOURCE_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

df_final_control = (

    spark.table(CONTROL_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

df_final_detail = (

    spark.table(RECON_DETAIL_VIEW)

    .filter(F.col("batch_id") == BATCH_ID)
)

df_final_summary = (

    spark.table(RECON_SUMMARY_VIEW)

    .filter(F.col("batch_id") == BATCH_ID)
)

assert df_final_control.count() > 0, \
    "Independent financial control unavailable"

print("PASS | Persistent financial objects readable")
print("PASS | Independent financial control available")


# ------------------------------------------------
# D. Validate independent source financial baseline
# ------------------------------------------------

source_baseline = (

    df_final_source

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(*TRANSACTION_KEYS)
        .alias("unique_transactions"),

        F.countDistinct("policy_id")
        .alias("unique_policies"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )

    .first()
)

assert source_baseline["total_records"] == (
    EXPECTED_RECORDS
)

assert source_baseline["unique_transactions"] == (
    EXPECTED_TRANSACTIONS
)

assert source_baseline["unique_policies"] == (
    EXPECTED_POLICIES
)

assert source_baseline["total_gwp"] == (
    EXPECTED_GWP
)

print("PASS | Independent source financial baseline")


# ------------------------------------------------
# E. Validate financial stage coverage
# ------------------------------------------------

actual_stages = {

    row["data_stage"]

    for row in (

        df_final_detail

        .select("data_stage")

        .distinct()

        .collect()
    )
}

assert actual_stages == set(EXPECTED_STAGES), \
    f"Unexpected financial stages: {actual_stages}"

print("PASS | All five financial stages available")


# ------------------------------------------------
# F. Validate financial precision
# ------------------------------------------------

assert (

    df_final_detail.schema["premium_amount"]

    .dataType.simpleString()

    == "decimal(18,2)"
)

for column in [

    "source_gwp",

    "target_gwp",

    "net_gwp_variance",

    "absolute_gwp_variance"
]:

    assert (

        df_final_summary.schema[column]

        .dataType.simpleString()

        .startswith("decimal(")
    ), f"Invalid financial data type: {column}"

print("PASS | Financial decimal precision")


# ------------------------------------------------
# G. Validate transaction-stage business keys
# ------------------------------------------------

duplicate_detail_keys = (

    df_final_detail

    .groupBy(

        "data_stage",

        *TRANSACTION_KEYS
    )

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert duplicate_detail_keys == 0, \
    "Duplicate transaction-stage business keys"

print("PASS | Transaction-stage business key uniqueness")


# ------------------------------------------------
# H. Compare every stage against independent source
# ------------------------------------------------

financial_columns = [

    "transaction_id",

    "policy_id",

    "source_system",

    "line_of_business",

    "state",

    "transaction_type",

    "transaction_date",

    "accounting_date",

    "accounting_period",

    "premium_amount",

    "currency_code",

    "batch_id"
]

df_source_comparison = (

    df_final_source

    .select(*financial_columns)
)

stage_validation_results = []

for stage in EXPECTED_STAGES:

    df_stage = (

        df_final_detail

        .filter(F.col("data_stage") == stage)

        .select(*financial_columns)
    )

    source_minus_stage = (

        df_source_comparison

        .exceptAll(df_stage)

        .count()
    )

    stage_minus_source = (

        df_stage

        .exceptAll(df_source_comparison)

        .count()
    )

    stage_validation_results.append(

        (

            stage,

            source_minus_stage,

            stage_minus_source,

            "PASS"

            if source_minus_stage == 0

            and stage_minus_source == 0

            else "FAIL"
        )
    )

    assert source_minus_stage == 0, \
        f"{stage}: Missing or modified financial records"

    assert stage_minus_source == 0, \
        f"{stage}: Unexpected or modified financial records"

    print(f"PASS | SOURCE versus {stage}")


df_stage_validation = spark.createDataFrame(

    stage_validation_results,

    [

        "data_stage",

        "source_minus_stage",

        "stage_minus_source",

        "validation_status"
    ]
)

display(df_stage_validation)


# ------------------------------------------------
# I. Validate reconciliation summary reporting grain
# ------------------------------------------------

summary_keys = [

    "reconciliation_path",

    *AGGREGATION_DIMENSIONS
]

duplicate_summary_keys = (

    df_final_summary

    .groupBy(*summary_keys)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert duplicate_summary_keys == 0, \
    "Duplicate financial summary reporting keys"

print("PASS | Financial summary reporting grain")


# ------------------------------------------------
# J. Validate financial calculation consistency
# ------------------------------------------------

invalid_financial_calculations = (

    df_final_summary

    .filter(

        F.col("source_gwp").isNull()

        | F.col("target_gwp").isNull()

        | F.col("net_gwp_variance").isNull()

        | F.col("absolute_gwp_variance").isNull()

        | (

            F.col("net_gwp_variance")

            != (

                F.col("target_gwp")

                - F.col("source_gwp")
            )
        )

        | (

            F.col("absolute_gwp_variance")

            < F.abs(F.col("net_gwp_variance"))
        )

        | (

            F.col("record_variance")

            != (

                F.col("target_records")

                - F.col("source_records")
            )
        )

        | (

            F.col("transaction_variance")

            != (

                F.col("target_transactions")

                - F.col("source_transactions")
            )
        )
    )

    .count()
)

assert invalid_financial_calculations == 0, \
    "Invalid reconciliation financial calculations"

print("PASS | Financial calculation consistency")


# ------------------------------------------------
# K. Validate reconciliation status consistency
# ------------------------------------------------

df_status_validation = (

    df_final_summary

    .withColumn(

        "expected_status",

        F.when(

            (F.col("exception_count") == 0)

            & (F.col("record_variance") == 0)

            & (F.col("transaction_variance") == 0)

            & (F.col("net_gwp_variance") == ZERO)

            & (F.col("absolute_gwp_variance") == ZERO),

            "PASS"

        ).otherwise("FAIL")
    )
)

invalid_status_records = (

    df_status_validation

    .filter(

        ~F.col("reconciliation_status").eqNullSafe(

            F.col("expected_status")
        )
    )

    .count()
)

assert invalid_status_records == 0, \
    "Inconsistent reconciliation status"

print("PASS | Reconciliation status consistency")


# ------------------------------------------------
# L. Validate all reconciliation paths
# ------------------------------------------------

df_final_path_summary = (

    df_final_summary

    .groupBy(

        "reconciliation_path",

        "source_stage",

        "target_stage"
    )

    .agg(

        F.count("*")
        .alias("reporting_groups"),

        F.sum("source_records")
        .alias("source_records"),

        F.sum("target_records")
        .alias("target_records"),

        F.sum("source_transactions")
        .alias("source_transactions"),

        F.sum("target_transactions")
        .alias("target_transactions"),

        F.sum("source_gwp")
        .alias("source_gwp"),

        F.sum("target_gwp")
        .alias("target_gwp"),

        F.sum("net_gwp_variance")
        .alias("net_gwp_variance"),

        F.sum("absolute_gwp_variance")
        .alias("absolute_gwp_variance"),

        F.sum("exception_count")
        .alias("exception_count"),

        F.sum(

            F.when(

                F.col("reconciliation_status") == "PASS",

                0

            ).otherwise(1)

        ).alias("failed_groups")
    )

    .withColumn(

        "reconciliation_status",

        F.when(

            F.col("failed_groups") == 0,

            "PASS"

        ).otherwise("FAIL")
    )
)

final_path_results = df_final_path_summary.collect()

actual_paths = {

    (

        row["reconciliation_path"],

        row["source_stage"],

        row["target_stage"]
    )

    for row in final_path_results
}

assert actual_paths == set(RECONCILIATION_PATHS), \
    "Reconciliation path coverage mismatch"

for row in final_path_results:

    assert row["reporting_groups"] == EXPECTED_AGG_GROUPS

    assert row["source_records"] == EXPECTED_RECORDS

    assert row["target_records"] == EXPECTED_RECORDS

    assert row["source_transactions"] == EXPECTED_TRANSACTIONS

    assert row["target_transactions"] == EXPECTED_TRANSACTIONS

    assert row["source_gwp"] == EXPECTED_GWP

    assert row["target_gwp"] == EXPECTED_GWP

    assert row["net_gwp_variance"] == ZERO

    assert row["absolute_gwp_variance"] == ZERO

    assert row["exception_count"] == 0

    assert row["failed_groups"] == 0

    assert row["reconciliation_status"] == "PASS"

    print(

        "PASS |",

        row["reconciliation_path"]
    )

display(

    df_final_path_summary

    .orderBy("reconciliation_path")
)


# ------------------------------------------------
# M. Calculate final notebook validation metrics
# ------------------------------------------------

detail_record_count = df_final_detail.count()

summary_record_count = sum(

    row["reporting_groups"]

    for row in final_path_results
)

total_transaction_differences = sum(

    row[1] + row[2]

    for row in stage_validation_results
)

total_exceptions = sum(

    row["exception_count"]

    for row in final_path_results
)

failed_paths = sum(

    1 for row in final_path_results

    if row["reconciliation_status"] != "PASS"
)

failed_groups = sum(

    row["failed_groups"]

    for row in final_path_results
)

assert detail_record_count == (

    EXPECTED_RECORDS * len(EXPECTED_STAGES)
)

assert summary_record_count == (

    EXPECTED_AGG_GROUPS * len(RECONCILIATION_PATHS)
)

assert total_transaction_differences == 0

assert total_exceptions == 0

assert failed_paths == 0

assert failed_groups == 0


# ------------------------------------------------
# N. Display final notebook completion summary
# ------------------------------------------------

print("==========================================")
print("FINAL RECONCILIATION VIEW SUMMARY")
print("==========================================")

print("Batch ID                  :", BATCH_ID)

print("Financial stages          :", len(actual_stages))

print("Reconciliation paths      :", len(actual_paths))

print("Transaction-stage records :", detail_record_count)

print("Summary records           :", summary_record_count)

print("------------------------------------------")

print("Transactions per stage    :", EXPECTED_TRANSACTIONS)

print("Policies per stage        :", EXPECTED_POLICIES)

print("GWP per stage             :", EXPECTED_GWP)

print("------------------------------------------")

print("Duplicate detail keys     :", duplicate_detail_keys)

print("Duplicate summary keys    :", duplicate_summary_keys)

print("Transaction differences   :", total_transaction_differences)

print("Invalid calculations      :", invalid_financial_calculations)

print("Invalid status records    :", invalid_status_records)

print("Financial exceptions      :", total_exceptions)

print("Failed groups             :", failed_groups)

print("Failed paths              :", failed_paths)

print("==========================================")
print("FINAL RECONCILIATION VIEW VALIDATION: PASS")
print("==========================================")

print("Clean financial baseline verified")

print("Both persistent reconciliation views validated")

print("Finance Dashboard data ready")

print("Finance Genie data ready")

print("FINANCIAL RECONCILIATION NOTEBOOK COMPLETED")

print("==========================================")

# COMMAND ----------

