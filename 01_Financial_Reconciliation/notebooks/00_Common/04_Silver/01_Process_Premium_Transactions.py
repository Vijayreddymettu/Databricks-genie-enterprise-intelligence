# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC # Silver Financial Transaction Processing
# MAGIC
# MAGIC ## Project
# MAGIC Enterprise Insurance Conversational Intelligence
# MAGIC
# MAGIC ## Use Case
# MAGIC Financial Reconciliation using Databricks Genie
# MAGIC
# MAGIC ## Purpose
# MAGIC Transform validated Bronze financial transactions
# MAGIC into standardized, validated and trusted Silver
# MAGIC financial data products.
# MAGIC
# MAGIC ## Source Table
# MAGIC insurance_genie.bronze.premium_transactions
# MAGIC
# MAGIC ## Target Table
# MAGIC insurance_genie.silver.premium_transactions
# MAGIC
# MAGIC ## Quarantine Table
# MAGIC insurance_genie.silver.premium_transactions_quarantine
# MAGIC
# MAGIC ## Processing Objectives
# MAGIC - Read persistent Bronze financial transactions.
# MAGIC - Validate financial schema and data completeness.
# MAGIC - Standardize financial and business attributes.
# MAGIC - Apply financial data quality rules.
# MAGIC - Identify business-level duplicate transactions.
# MAGIC - Separate valid and rejected records.
# MAGIC - Persist valid transactions using Delta MERGE.
# MAGIC - Preserve rejected transactions for investigation.
# MAGIC - Perform Bronze-to-Silver financial reconciliation.
# MAGIC - Validate processing idempotency.
# MAGIC
# MAGIC ## Financial Baseline
# MAGIC - Total records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC
# MAGIC ## Production Considerations
# MAGIC Bronze data must remain unchanged.
# MAGIC
# MAGIC Silver processing must be deterministic,
# MAGIC auditable and restartable.
# MAGIC
# MAGIC Invalid financial transactions must not be
# MAGIC silently discarded or corrected without
# MAGIC approved business rules.
# MAGIC
# MAGIC Financial discrepancies must be traceable
# MAGIC to their original source transactions.
# MAGIC
# MAGIC This notebook consumes persistent Bronze data
# MAGIC and does not depend on execution of any
# MAGIC previous notebook.

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 1. Initialize Silver Configuration
# MAGIC
# MAGIC ### Purpose
# MAGIC Define centralized configuration parameters
# MAGIC for Silver financial transaction processing.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Configure the Unity Catalog namespace.
# MAGIC - Define persistent Bronze input table.
# MAGIC - Define Silver target and quarantine tables.
# MAGIC - Define the independent financial control table.
# MAGIC - Configure financial batch and currency.
# MAGIC - Define the composite transaction key.
# MAGIC - Define supported financial transaction types.
# MAGIC - Define expected financial baseline metrics.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC All configuration parameters are initialized
# MAGIC successfully before processing begins.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Centralized configuration avoids repeated
# MAGIC hardcoded values throughout the notebook.
# MAGIC
# MAGIC In production, environment-specific parameters
# MAGIC should be supplied through job parameters
# MAGIC or approved configuration mechanisms.
# MAGIC
# MAGIC Expected financial metrics should be obtained
# MAGIC from independent source control records.
# MAGIC
# MAGIC Fixed expected values in this lab provide
# MAGIC an additional verification of the known
# MAGIC synthetic financial baseline.

# COMMAND ----------

# 1. Initialize Silver Configuration

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from decimal import Decimal
from time import perf_counter

# ------------------------------------------------
# A. Catalog and table configuration
# ------------------------------------------------

CATALOG = "insurance_genie"

BRONZE_TABLE = (
    f"{CATALOG}.bronze.premium_transactions"
)

SILVER_TABLE = (
    f"{CATALOG}.silver.premium_transactions"
)

QUARANTINE_TABLE = (
    f"{CATALOG}.silver.premium_transactions_quarantine"
)

CONTROL_TABLE = (
    f"{CATALOG}.audit.source_financial_control"
)

SOURCE_TABLE = (
    f"{CATALOG}.audit.source_premium_snapshot"
)


# ------------------------------------------------
# B. Financial batch configuration
# ------------------------------------------------

BATCH_ID = "FIN_BATCH_20260630_001"

CURRENCY_CODE = "USD"

SOURCE_SYSTEMS = [
    "GUIDEWIRE",
    "LEGACY_PAS"
]

TRANSACTION_TYPES = [
    "NEW_BUSINESS",
    "RENEWAL",
    "ENDORSEMENT",
    "CANCELLATION"
]

TRANSACTION_KEYS = [
    "source_system",
    "transaction_id"
]


# ------------------------------------------------
# C. Expected financial baseline
# ------------------------------------------------

EXPECTED_RECORDS = 10000

EXPECTED_TRANSACTIONS = 10000

EXPECTED_POLICIES = 4000

EXPECTED_GWP = Decimal("92497348.23")

EXPECTED_FILES = 12

EXPECTED_PREMIUM_TYPE = "decimal(18,2)"


# ------------------------------------------------
# D. Display configuration
# ------------------------------------------------

print("==========================================")
print("SILVER PROCESSING CONFIGURATION")
print("==========================================")

print(f"Catalog             : {CATALOG}")
print(f"Bronze table        : {BRONZE_TABLE}")
print(f"Silver table        : {SILVER_TABLE}")
print(f"Quarantine table    : {QUARANTINE_TABLE}")
print(f"Control table       : {CONTROL_TABLE}")
print(f"Source table        : {SOURCE_TABLE}")
print(f"Batch ID            : {BATCH_ID}")
print(f"Currency            : {CURRENCY_CODE}")
print(f"Source systems      : {SOURCE_SYSTEMS}")
print(f"Transaction types   : {TRANSACTION_TYPES}")
print(f"Transaction keys    : {TRANSACTION_KEYS}")
print(f"Expected records    : {EXPECTED_RECORDS}")
print(f"Expected transactions: {EXPECTED_TRANSACTIONS}")
print(f"Expected policies   : {EXPECTED_POLICIES}")
print(f"Expected GWP        : {EXPECTED_GWP}")
print(f"Expected files      : {EXPECTED_FILES}")
print(f"Premium data type   : {EXPECTED_PREMIUM_TYPE}")

print("==========================================")
print("SILVER CONFIGURATION INITIALIZED")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 2. Validate Persistent Bronze Input
# MAGIC
# MAGIC ### Purpose
# MAGIC Independently validate persistent Bronze financial
# MAGIC transactions before initiating Silver processing.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Verify Bronze and financial control tables exist.
# MAGIC - Read persistent Bronze financial transactions.
# MAGIC - Read independent source financial control totals.
# MAGIC - Select the required financial batch.
# MAGIC - Validate required source and metadata columns.
# MAGIC - Validate financial decimal precision.
# MAGIC - Validate batch, currency and source systems.
# MAGIC - Calculate Bronze financial metrics.
# MAGIC - Compare Bronze metrics against source controls.
# MAGIC - Display source-specific financial totals.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Total records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Distinct source files: 12
# MAGIC - Financial variance: 0.00 USD
# MAGIC - Input validation status: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Each processing layer must independently
# MAGIC validate its persistent input.
# MAGIC
# MAGIC A successful upstream notebook execution
# MAGIC does not guarantee that its output remains
# MAGIC complete or unchanged.
# MAGIC
# MAGIC Financial validation should use independent
# MAGIC source control totals rather than relying
# MAGIC only on upstream execution status.
# MAGIC
# MAGIC This section validates the clean financial
# MAGIC baseline. Business-level data quality rules
# MAGIC will be implemented in subsequent sections.

# COMMAND ----------

# 2. Validate Persistent Bronze Input

# ------------------------------------------------
# A. Validate persistent table availability
# ------------------------------------------------

for table_name in [BRONZE_TABLE, CONTROL_TABLE]:

    assert spark.catalog.tableExists(table_name), \
        f"Required table not found: {table_name}"

    print(f"PASS | Table available: {table_name}")


# ------------------------------------------------
# B. Read persistent Bronze and control data
# ------------------------------------------------

df_bronze = (
    spark.table(BRONZE_TABLE)
    .filter(F.col("batch_id") == BATCH_ID)
)

df_control = (
    spark.table(CONTROL_TABLE)
    .filter(
        (F.col("batch_id") == BATCH_ID) &
        (F.col("currency_code") == CURRENCY_CODE)
    )
)

assert df_control.count() == 1, \
    "Expected exactly one financial control record"

control_record = df_control.first()

print("PASS | Independent financial control available")


# ------------------------------------------------
# C. Validate required Bronze columns
# ------------------------------------------------

required_columns = [
    "record_id",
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
    "batch_id",
    "ingestion_timestamp",
    "_rescued_data",
    "source_file_path",
    "source_file_name",
    "source_file_size",
    "source_file_modification_time",
    "bronze_ingestion_timestamp",
    "ingestion_method"
]

missing_columns = [
    column
    for column in required_columns
    if column not in df_bronze.columns
]

assert not missing_columns, \
    f"Missing required columns: {missing_columns}"

print(f"PASS | Required columns: {len(required_columns)}")


# ------------------------------------------------
# D. Validate financial data types
# ------------------------------------------------

premium_type = (
    df_bronze.schema["premium_amount"]
    .dataType.simpleString()
)

assert premium_type == EXPECTED_PREMIUM_TYPE, \
    f"Invalid premium data type: {premium_type}"

print(f"PASS | Premium data type: {premium_type}")

for date_column in [
    "transaction_date",
    "accounting_date"
]:

    actual_type = (
        df_bronze.schema[date_column]
        .dataType.simpleString()
    )

    assert actual_type == "date", \
        f"Invalid date type: {date_column}"

    print(f"PASS | {date_column}: {actual_type}")


# ------------------------------------------------
# E. Calculate Bronze financial metrics
# ------------------------------------------------

bronze_metrics = (
    df_bronze
    .agg(
        F.count("*")
        .alias("total_records"),

        F.countDistinct(*TRANSACTION_KEYS)
        .alias("unique_transactions"),

        F.countDistinct("policy_id")
        .alias("unique_policies"),

        F.sum("premium_amount")
        .alias("total_gwp"),

        F.countDistinct("source_file_path")
        .alias("distinct_source_files")
    )
    .first()
)


# ------------------------------------------------
# F. Compare against independent source controls
# ------------------------------------------------

expected_metrics = {
    "total_records": EXPECTED_RECORDS,
    "unique_transactions": EXPECTED_TRANSACTIONS,
    "unique_policies": EXPECTED_POLICIES,
    "total_gwp": EXPECTED_GWP
}

for metric, expected_value in expected_metrics.items():

    source_value = control_record[metric]
    bronze_value = bronze_metrics[metric]

    assert source_value == expected_value, \
        f"Source control baseline mismatch: {metric}"

    assert bronze_value == source_value, \
        f"Bronze financial mismatch: {metric}"

    print(f"PASS | {metric}: {bronze_value}")


# Validate original file traceability

assert bronze_metrics["distinct_source_files"] == EXPECTED_FILES

print(
    "PASS | Distinct source files: "
    f"{bronze_metrics['distinct_source_files']}"
)


# ------------------------------------------------
# G. Validate batch, currency and source systems
# ------------------------------------------------

invalid_metadata_count = (
    df_bronze
    .filter(
        F.col("currency_code").isNull() |
        F.col("source_system").isNull() |
        (F.col("currency_code") != CURRENCY_CODE) |
        (~F.col("source_system").isin(SOURCE_SYSTEMS))
    )
    .count()
)

assert invalid_metadata_count == 0, \
    "Invalid currency or source system detected"

actual_source_systems = {
    row["source_system"]
    for row in df_bronze
        .select("source_system")
        .distinct()
        .collect()
}

assert actual_source_systems == set(SOURCE_SYSTEMS), \
    "Expected source systems do not match"

print("PASS | Selected financial batch")
print("PASS | Currency and source systems")


# ------------------------------------------------
# H. Display source-specific financial metrics
# ------------------------------------------------

display(
    df_bronze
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


# ------------------------------------------------
# I. Final financial validation summary
# ------------------------------------------------

gwp_variance = (
    bronze_metrics["total_gwp"] -
    control_record["total_gwp"]
)

assert gwp_variance == Decimal("0.00")

print("==========================================")
print("SILVER INPUT VALIDATION SUMMARY")
print("==========================================")

print(f"Batch ID          : {BATCH_ID}")
print(f"Source records    : {control_record['total_records']}")
print(f"Bronze records    : {bronze_metrics['total_records']}")
print(f"Source GWP        : {control_record['total_gwp']}")
print(f"Bronze GWP        : {bronze_metrics['total_gwp']}")
print(f"GWP variance      : {gwp_variance}")

print("==========================================")
print("SILVER INPUT VALIDATION: PASS")
print("Bronze data is ready for standardization")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 3. Standardize Financial Transactions
# MAGIC
# MAGIC ### Purpose
# MAGIC Standardize financial transaction attributes
# MAGIC across multiple source systems before applying
# MAGIC Silver financial data quality rules.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Trim whitespace from business identifiers.
# MAGIC - Normalize transaction and policy identifiers.
# MAGIC - Normalize source system names.
# MAGIC - Normalize transaction types.
# MAGIC - Normalize state and currency codes.
# MAGIC - Trim line of business descriptions.
# MAGIC - Preserve transaction and accounting dates.
# MAGIC - Preserve the original accounting period.
# MAGIC - Preserve financial decimal precision.
# MAGIC - Preserve source file and ingestion metadata.
# MAGIC - Compare before-and-after financial metrics.
# MAGIC
# MAGIC ### Business Rules
# MAGIC Standardization must not modify premium amounts,
# MAGIC change accounting dates, remove transactions
# MAGIC or silently correct financial discrepancies.
# MAGIC
# MAGIC Accounting period inconsistencies must be
# MAGIC identified during financial data quality
# MAGIC validation rather than silently corrected.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Standardized records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Record variance: 0
# MAGIC - GWP variance: 0.00 USD
# MAGIC - Original metadata preserved
# MAGIC - Standardization validation: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Standardization rules must be approved by
# MAGIC business and source system owners.
# MAGIC
# MAGIC Identifier case normalization must only be
# MAGIC applied when identifiers are case-insensitive.
# MAGIC
# MAGIC Original Bronze transactions must remain
# MAGIC unchanged for financial traceability,
# MAGIC reprocessing and audit investigations.
# MAGIC
# MAGIC Standardization must not silently resolve
# MAGIC financial business rule violations.

# COMMAND ----------

# 3. Standardize Financial Transactions

# ------------------------------------------------
# A. Define standardization rules
# ------------------------------------------------

standardization_rules = {
    "transaction_id": F.upper(F.trim(F.col("transaction_id"))),

    "policy_id": F.upper(F.trim(F.col("policy_id"))),

    "source_system": F.upper(F.trim(F.col("source_system"))),

    "transaction_type": F.upper(F.trim(F.col("transaction_type"))),

    "state": F.upper(F.trim(F.col("state"))),

    "currency_code": F.upper(F.trim(F.col("currency_code"))),

    "line_of_business": F.trim(F.col("line_of_business")),

    "accounting_period": F.trim(F.col("accounting_period"))
}


# ------------------------------------------------
# B. Apply standardization rules
# ------------------------------------------------

df_standardized = df_bronze.withColumns(
    standardization_rules
)

print("PASS | Standardization rules applied")

print(
    f"Standardized columns: "
    f"{len(standardization_rules)}"
)


# ------------------------------------------------
# C. Validate original columns are preserved
# ------------------------------------------------

assert df_standardized.columns == df_bronze.columns, \
    "Original Bronze columns changed"

print("PASS | Original Bronze columns preserved")


# ------------------------------------------------
# D. Validate financial precision
# ------------------------------------------------

premium_type = (
    df_standardized.schema["premium_amount"]
    .dataType.simpleString()
)

assert premium_type == EXPECTED_PREMIUM_TYPE, \
    "Financial decimal precision changed"

print(f"PASS | Premium data type: {premium_type}")


# ------------------------------------------------
# E. Calculate standardized financial metrics
# ------------------------------------------------

standardized_metrics = (
    df_standardized
    .agg(
        F.count("*")
        .alias("total_records"),

        F.countDistinct(*TRANSACTION_KEYS)
        .alias("unique_transactions"),

        F.countDistinct("policy_id")
        .alias("unique_policies"),

        F.sum("premium_amount")
        .alias("total_gwp"),

        F.countDistinct("source_file_path")
        .alias("distinct_source_files")
    )
    .first()
)


# ------------------------------------------------
# F. Compare before-and-after metrics
# ------------------------------------------------

for metric in [
    "total_records",
    "unique_transactions",
    "unique_policies",
    "total_gwp",
    "distinct_source_files"
]:

    assert standardized_metrics[metric] == bronze_metrics[metric], \
        f"Standardization changed financial metric: {metric}"

    print(
        f"PASS | {metric}: "
        f"{standardized_metrics[metric]}"
    )


# ------------------------------------------------
# G. Validate non-standardized columns are unchanged
# ------------------------------------------------

preserved_columns = [
    column
    for column in df_bronze.columns
    if column not in standardization_rules
]

df_original_preserved = (
    df_bronze.select(*preserved_columns)
)

df_standardized_preserved = (
    df_standardized.select(*preserved_columns)
)

removed_or_changed = (
    df_original_preserved
    .exceptAll(df_standardized_preserved)
    .count()
)

added_or_changed = (
    df_standardized_preserved
    .exceptAll(df_original_preserved)
    .count()
)

assert removed_or_changed == 0, \
    "Original financial or metadata values changed"

assert added_or_changed == 0, \
    "Unexpected financial or metadata values introduced"

print("PASS | Original premium amounts preserved")
print("PASS | Original financial dates preserved")
print("PASS | Source file and ingestion metadata preserved")


# ------------------------------------------------
# H. Display standardized financial transactions
# ------------------------------------------------

display(
    df_standardized
    .select(
        "transaction_id",
        "policy_id",
        "source_system",
        "transaction_type",
        "line_of_business",
        "state",
        "accounting_period",
        "premium_amount",
        "currency_code"
    )
    .orderBy("transaction_id")
    .limit(10)
)


# ------------------------------------------------
# I. Calculate final financial variances
# ------------------------------------------------

record_variance = (
    standardized_metrics["total_records"] -
    bronze_metrics["total_records"]
)

gwp_variance = (
    standardized_metrics["total_gwp"] -
    bronze_metrics["total_gwp"]
)

assert record_variance == 0

assert gwp_variance == Decimal("0.00")


# ------------------------------------------------
# J. Display standardization validation summary
# ------------------------------------------------

print("==========================================")
print("FINANCIAL STANDARDIZATION SUMMARY")
print("==========================================")

print(f"Input records        : {bronze_metrics['total_records']}")
print(f"Standardized records : {standardized_metrics['total_records']}")
print(f"Record variance      : {record_variance}")

print(f"Input GWP            : {bronze_metrics['total_gwp']}")
print(f"Standardized GWP     : {standardized_metrics['total_gwp']}")
print(f"GWP variance         : {gwp_variance}")

print(f"Standardized columns : {len(standardization_rules)}")
print(f"Preserved columns    : {len(preserved_columns)}")

print("==========================================")
print("FINANCIAL STANDARDIZATION: PASS")
print("Data is ready for financial quality rules")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 4. Apply Financial Data Quality Rules
# MAGIC
# MAGIC ### Purpose
# MAGIC Apply deterministic financial business rules
# MAGIC to standardized insurance premium transactions.
# MAGIC
# MAGIC Identify invalid financial transactions without
# MAGIC silently modifying or discarding source values.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Define 13 financial data quality rules.
# MAGIC - Assign a unique identifier to each rule.
# MAGIC - Evaluate every applicable rule for each record.
# MAGIC - Capture all failed rule identifiers.
# MAGIC - Capture descriptive failure reasons.
# MAGIC - Calculate the number of failed rules.
# MAGIC - Assign PASS or FAIL status.
# MAGIC - Generate a rule-level validation summary.
# MAGIC - Validate financial record completeness.
# MAGIC - Preserve original financial amounts.
# MAGIC
# MAGIC ### Data Quality Output Columns
# MAGIC - dq_failed_rules
# MAGIC - dq_failure_reasons
# MAGIC - dq_failure_count
# MAGIC - dq_status
# MAGIC
# MAGIC ### Business Rules
# MAGIC New business and renewal premiums must be positive.
# MAGIC
# MAGIC Cancellation premiums must be negative.
# MAGIC
# MAGIC Endorsement premiums may be positive or negative
# MAGIC but must be non-zero under the current lab rules.
# MAGIC
# MAGIC Accounting periods must match accounting dates.
# MAGIC
# MAGIC Only approved source systems, transaction types
# MAGIC and currencies are permitted.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Rules configured: 13
# MAGIC - Input records: 10,000
# MAGIC - Passed records: 10,000
# MAGIC - Failed records: 0
# MAGIC - Total rule violations: 0
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Financial variance: 0.00 USD
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Financial data quality rules must be approved
# MAGIC by Finance and business stakeholders.
# MAGIC
# MAGIC A transaction may violate multiple rules.
# MAGIC
# MAGIC All violations must be captured rather than
# MAGIC reporting only the first failure.
# MAGIC
# MAGIC Invalid transactions must remain available
# MAGIC for quarantine, reconciliation and investigation.
# MAGIC
# MAGIC Data quality classification must not silently
# MAGIC correct premium amounts or accounting periods.
# MAGIC
# MAGIC The current dataset represents a clean baseline.
# MAGIC Controlled negative test scenarios will be
# MAGIC introduced separately.

# COMMAND ----------

# 4. Apply Financial Data Quality Rules

# ------------------------------------------------
# A. Define financial data quality rules
# ------------------------------------------------

dq_rules = [

    (
        "DQ-001",
        "Missing transaction identifier",
        F.col("transaction_id").isNull() |
        (F.trim(F.col("transaction_id")) == "")
    ),

    (
        "DQ-002",
        "Missing policy identifier",
        F.col("policy_id").isNull() |
        (F.trim(F.col("policy_id")) == "")
    ),

    (
        "DQ-003",
        "Unsupported source system",
        F.col("source_system").isNull() |
        (~F.col("source_system").isin(SOURCE_SYSTEMS))
    ),

    (
        "DQ-004",
        "Unsupported transaction type",
        F.col("transaction_type").isNull() |
        (~F.col("transaction_type").isin(TRANSACTION_TYPES))
    ),

    (
        "DQ-005",
        "Missing premium amount",
        F.col("premium_amount").isNull()
    ),

    (
        "DQ-006",
        "Invalid new business premium",
        (F.col("transaction_type") == "NEW_BUSINESS") &
        (F.col("premium_amount") <= 0)
    ),

    (
        "DQ-007",
        "Invalid renewal premium",
        (F.col("transaction_type") == "RENEWAL") &
        (F.col("premium_amount") <= 0)
    ),

    (
        "DQ-008",
        "Invalid cancellation premium",
        (F.col("transaction_type") == "CANCELLATION") &
        (F.col("premium_amount") >= 0)
    ),

    (
        "DQ-009",
        "Invalid endorsement premium",
        (F.col("transaction_type") == "ENDORSEMENT") &
        (F.col("premium_amount") == 0)
    ),

    (
        "DQ-010",
        "Missing accounting date",
        F.col("accounting_date").isNull()
    ),

    (
        "DQ-011",
        "Accounting period mismatch",
        F.col("accounting_date").isNotNull() &
        (
            F.col("accounting_period").isNull() |
            (
                F.col("accounting_period") !=
                F.date_format(
                    F.col("accounting_date"),
                    "yyyy-MM"
                )
            )
        )
    ),

    (
        "DQ-012",
        "Invalid currency code",
        F.col("currency_code").isNull() |
        (F.col("currency_code") != CURRENCY_CODE)
    ),

    (
        "DQ-013",
        "Unexpected rescued data",
        F.col("_rescued_data").isNotNull()
    )
]

assert len(dq_rules) == 13

print(f"PASS | Financial DQ rules configured: {len(dq_rules)}")


# ------------------------------------------------
# B. Capture all failed rule identifiers
# ------------------------------------------------

failed_rule_expressions = [

    F.when(
        condition,
        F.lit(rule_id)
    )

    for rule_id, reason, condition in dq_rules
]


# ------------------------------------------------
# C. Capture all financial failure reasons
# ------------------------------------------------

failure_reason_expressions = [

    F.when(
        condition,
        F.lit(reason)
    )

    for rule_id, reason, condition in dq_rules
]


# ------------------------------------------------
# D. Apply financial data quality rules
# ------------------------------------------------

df_dq_validated = (

    df_standardized

    .withColumns({

        "dq_failed_rules": F.filter(
            F.array(*failed_rule_expressions),
            lambda x: x.isNotNull()
        ),

        "dq_failure_reasons": F.filter(
            F.array(*failure_reason_expressions),
            lambda x: x.isNotNull()
        )
    })

    .withColumn(
        "dq_failure_count",
        F.size(F.col("dq_failed_rules"))
    )

    .withColumn(
        "dq_status",
        F.when(
            F.col("dq_failure_count") == 0,
            F.lit("PASS")
        ).otherwise(F.lit("FAIL"))
    )
)

print("PASS | Financial DQ rules applied")


# ------------------------------------------------
# E. Validate data quality output columns
# ------------------------------------------------

dq_columns = [
    "dq_failed_rules",
    "dq_failure_reasons",
    "dq_failure_count",
    "dq_status"
]

for column in dq_columns:

    assert column in df_dq_validated.columns, \
        f"Missing DQ output column: {column}"

    print(f"PASS | DQ output column: {column}")


# ------------------------------------------------
# F. Calculate financial DQ metrics
# ------------------------------------------------

dq_metrics = (

    df_dq_validated

    .agg(

        F.count("*")
        .alias("total_records"),

        F.count(
            F.when(
                F.col("dq_status") == "PASS",
                1
            )
        ).alias("passed_records"),

        F.count(
            F.when(
                F.col("dq_status") == "FAIL",
                1
            )
        ).alias("failed_records"),

        F.sum("dq_failure_count")
        .alias("total_rule_violations"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )

    .first()
)


# ------------------------------------------------
# G. Generate rule-level validation summary
# ------------------------------------------------

df_rule_catalog = spark.createDataFrame(

    [
        (rule_id, reason)
        for rule_id, reason, condition in dq_rules
    ],

    ["rule_id", "failure_reason"]
)

df_rule_violations = (

    df_dq_validated

    .select(
        F.explode("dq_failed_rules")
        .alias("rule_id")
    )

    .groupBy("rule_id")

    .agg(
        F.count("*").alias("failed_records")
    )
)

df_dq_rule_summary = (

    df_rule_catalog

    .join(
        df_rule_violations,
        on="rule_id",
        how="left"
    )

    .fillna(
        0,
        subset=["failed_records"]
    )

    .withColumn(
        "rule_status",
        F.when(
            F.col("failed_records") == 0,
            "PASS"
        ).otherwise("FAIL")
    )

    .orderBy("rule_id")
)

display(df_dq_rule_summary)


# ------------------------------------------------
# H. Validate financial record completeness
# ------------------------------------------------

assert (
    dq_metrics["passed_records"] +
    dq_metrics["failed_records"]
    == dq_metrics["total_records"]
), "DQ classification record count mismatch"

assert (
    dq_metrics["total_records"] ==
    standardized_metrics["total_records"]
), "Records lost during DQ classification"

assert (
    dq_metrics["total_gwp"] ==
    standardized_metrics["total_gwp"]
), "Premium amounts changed during DQ classification"

print("PASS | All financial records accounted for")
print("PASS | Original financial amounts preserved")


# ------------------------------------------------
# I. Display rejected financial transactions
# ------------------------------------------------

df_dq_exceptions = (

    df_dq_validated

    .filter(F.col("dq_status") == "FAIL")

    .select(
        "source_system",
        "transaction_id",
        "policy_id",
        "transaction_type",
        "accounting_period",
        "premium_amount",
        "dq_failed_rules",
        "dq_failure_reasons",
        "dq_failure_count"
    )
)

display(df_dq_exceptions)


# ------------------------------------------------
# J. Calculate financial variance
# ------------------------------------------------

gwp_variance = (

    dq_metrics["total_gwp"] -
    standardized_metrics["total_gwp"]
)

assert gwp_variance == Decimal("0.00")


# ------------------------------------------------
# K. Display final financial DQ summary
# ------------------------------------------------

print("==========================================")
print("FINANCIAL DATA QUALITY SUMMARY")
print("==========================================")

print(f"Rules configured      : {len(dq_rules)}")
print(f"Input records         : {dq_metrics['total_records']}")
print(f"Passed records        : {dq_metrics['passed_records']}")
print(f"Failed records        : {dq_metrics['failed_records']}")
print(f"Total rule violations : {dq_metrics['total_rule_violations']}")
print(f"Total GWP             : {dq_metrics['total_gwp']}")
print(f"GWP variance          : {gwp_variance}")

print("==========================================")

# Clean baseline validation

assert dq_metrics["failed_records"] == 0, \
    "Unexpected DQ failures in clean financial baseline"

assert dq_metrics["total_rule_violations"] == 0, \
    "Unexpected rule violations in clean baseline"

print("FINANCIAL DATA QUALITY VALIDATION: PASS")
print("Data is ready for business-level deduplication")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 5. Perform Business-Level Deduplication
# MAGIC
# MAGIC ### Purpose
# MAGIC Identify duplicate insurance financial transactions
# MAGIC using the composite business transaction key.
# MAGIC
# MAGIC Retain duplicate transaction evidence for
# MAGIC financial reconciliation and audit investigations.
# MAGIC
# MAGIC ### Business Transaction Key
# MAGIC - source_system
# MAGIC - transaction_id
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Separate DQ-passed and DQ-failed records.
# MAGIC - Identify duplicate business transaction keys.
# MAGIC - Define a PySpark window specification.
# MAGIC - Rank transactions within each business key.
# MAGIC - Retain the first ranked transaction.
# MAGIC - Identify remaining duplicate transactions.
# MAGIC - Capture duplicate rejection reasons.
# MAGIC - Calculate duplicate financial impact.
# MAGIC - Validate record and financial completeness.
# MAGIC
# MAGIC ### Record Selection Strategy
# MAGIC Rank records using:
# MAGIC - Latest source ingestion timestamp.
# MAGIC - Latest Bronze ingestion timestamp.
# MAGIC - Source file path as a stable tie-breaker.
# MAGIC - Record identifier as a final tie-breaker.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Input records: 10,000
# MAGIC - DQ-passed records: 10,000
# MAGIC - DQ-failed records: 0
# MAGIC - Duplicate business keys: 0
# MAGIC - Duplicate records: 0
# MAGIC - Retained records: 10,000
# MAGIC - Retained GWP: 92,497,348.23 USD
# MAGIC - Duplicate GWP: 0.00 USD
# MAGIC - Unexplained financial variance: 0.00 USD
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Auto Loader checkpoint-based file processing
# MAGIC does not guarantee business transaction uniqueness.
# MAGIC
# MAGIC Business-level deduplication must use approved
# MAGIC transaction identifiers.
# MAGIC
# MAGIC Multiple financial transactions associated
# MAGIC with the same policy must be preserved.
# MAGIC
# MAGIC Conflicting financial transactions must not
# MAGIC be silently discarded.
# MAGIC
# MAGIC Production record selection should use source
# MAGIC CDC sequence numbers or authoritative source
# MAGIC version information when available.
# MAGIC
# MAGIC The current lab uses ingestion timestamps
# MAGIC and stable tie-breakers for record ranking.
# MAGIC
# MAGIC Duplicate records must remain available for
# MAGIC quarantine, reconciliation and investigation.

# COMMAND ----------

# 5. Perform Business-Level Deduplication

from pyspark.sql.window import Window

# ------------------------------------------------
# A. Separate DQ-passed and DQ-failed transactions
# ------------------------------------------------

df_dq_passed = (
    df_dq_validated
    .filter(F.col("dq_status") == "PASS")
)

df_dq_failed = (
    df_dq_validated
    .filter(F.col("dq_status") == "FAIL")
)

print("PASS | DQ-passed and DQ-failed records separated")


# ------------------------------------------------
# B. Identify duplicate business transaction keys
# ------------------------------------------------

df_duplicate_keys = (

    df_dq_passed

    .groupBy(*TRANSACTION_KEYS)

    .agg(
        F.count("*")
        .alias("occurrence_count"),

        F.sum("premium_amount")
        .alias("total_premium"),

        F.countDistinct("premium_amount")
        .alias("distinct_premium_amounts")
    )

    .filter(F.col("occurrence_count") > 1)
)

duplicate_key_count = df_duplicate_keys.count()

print(f"Duplicate business keys: {duplicate_key_count}")

display(df_duplicate_keys)


# ------------------------------------------------
# C. Define business deduplication window
# ------------------------------------------------

dedup_window = (

    Window

    .partitionBy(*TRANSACTION_KEYS)

    .orderBy(
        F.col("ingestion_timestamp").desc_nulls_last(),
        F.col("bronze_ingestion_timestamp").desc_nulls_last(),
        F.col("source_file_path").asc_nulls_last(),
        F.col("record_id").asc_nulls_last()
    )
)

print("PASS | Business deduplication window configured")


# ------------------------------------------------
# D. Rank financial transactions
# ------------------------------------------------

df_ranked = (

    df_dq_passed

    .withColumn(
        "dedup_rank",
        F.row_number().over(dedup_window)
    )
)

print("PASS | Business transaction ranking applied")


# ------------------------------------------------
# E. Identify retained financial transactions
# ------------------------------------------------

df_deduplicated = (

    df_ranked

    .filter(F.col("dedup_rank") == 1)

    .drop("dedup_rank")
)

print("PASS | Surviving transactions identified")


# ------------------------------------------------
# F. Capture duplicate financial transactions
# ------------------------------------------------

df_duplicates = (

    df_ranked

    .filter(F.col("dedup_rank") > 1)

    .withColumn(
        "duplicate_rule_id",
        F.lit("DEDUP-001")
    )

    .withColumn(
        "duplicate_reason",
        F.lit("Duplicate business transaction key")
    )
)

print("PASS | Duplicate transaction evidence captured")


# ------------------------------------------------
# G. Calculate financial metrics
# ------------------------------------------------

def calculate_financial_metrics(df):

    return (

        df.agg(

            F.count("*")
            .alias("total_records"),

            F.coalesce(
                F.sum("premium_amount"),
                F.lit(Decimal("0.00"))
            ).alias("total_gwp")

        ).first()
    )


input_metrics = calculate_financial_metrics(
    df_dq_validated
)

dq_passed_metrics = calculate_financial_metrics(
    df_dq_passed
)

dq_failed_metrics = calculate_financial_metrics(
    df_dq_failed
)

deduplicated_metrics = calculate_financial_metrics(
    df_deduplicated
)

duplicate_metrics = calculate_financial_metrics(
    df_duplicates
)


# ------------------------------------------------
# H. Validate retained business key uniqueness
# ------------------------------------------------

remaining_duplicate_keys = (

    df_deduplicated

    .groupBy(*TRANSACTION_KEYS)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert remaining_duplicate_keys == 0, \
    "Duplicate business keys remain after deduplication"

print("PASS | Retained business transaction keys are unique")


# ------------------------------------------------
# I. Validate record completeness
# ------------------------------------------------

accounted_records = (

    deduplicated_metrics["total_records"] +

    duplicate_metrics["total_records"] +

    dq_failed_metrics["total_records"]
)

record_variance = (

    input_metrics["total_records"] -

    accounted_records
)

assert record_variance == 0, \
    "Unexplained record variance after deduplication"

print("PASS | All financial records accounted for")


# ------------------------------------------------
# J. Validate financial completeness
# ------------------------------------------------

accounted_gwp = (

    deduplicated_metrics["total_gwp"] +

    duplicate_metrics["total_gwp"] +

    dq_failed_metrics["total_gwp"]
)

gwp_variance = (

    input_metrics["total_gwp"] -

    accounted_gwp
)

assert gwp_variance == Decimal("0.00"), \
    "Unexplained financial variance after deduplication"

print("PASS | All financial amounts accounted for")


# ------------------------------------------------
# K. Display duplicate transaction evidence
# ------------------------------------------------

display(

    df_duplicates

    .select(
        "source_system",
        "transaction_id",
        "policy_id",
        "transaction_type",
        "premium_amount",
        "source_file_name",
        "dedup_rank",
        "duplicate_rule_id",
        "duplicate_reason"
    )
)


# ------------------------------------------------
# L. Display financial processing summary
# ------------------------------------------------

print("==========================================")
print("BUSINESS DEDUPLICATION SUMMARY")
print("==========================================")

print(f"Input records          : {input_metrics['total_records']}")
print(f"DQ-passed records      : {dq_passed_metrics['total_records']}")
print(f"DQ-failed records      : {dq_failed_metrics['total_records']}")
print(f"Duplicate business keys: {duplicate_key_count}")
print(f"Duplicate records      : {duplicate_metrics['total_records']}")
print(f"Retained records       : {deduplicated_metrics['total_records']}")
print(f"Accounted records      : {accounted_records}")
print(f"Record variance        : {record_variance}")

print("------------------------------------------")

print(f"Input GWP              : {input_metrics['total_gwp']}")
print(f"Retained GWP           : {deduplicated_metrics['total_gwp']}")
print(f"Duplicate GWP          : {duplicate_metrics['total_gwp']}")
print(f"DQ-failed GWP          : {dq_failed_metrics['total_gwp']}")
print(f"Accounted GWP          : {accounted_gwp}")
print(f"Unexplained variance   : {gwp_variance}")

print("==========================================")


# ------------------------------------------------
# M. Validate clean financial baseline
# ------------------------------------------------

assert duplicate_key_count == 0, \
    "Unexpected duplicate keys in clean baseline"

assert duplicate_metrics["total_records"] == 0, \
    "Unexpected duplicate records in clean baseline"

assert deduplicated_metrics["total_records"] == EXPECTED_RECORDS

assert deduplicated_metrics["total_gwp"] == EXPECTED_GWP

print("BUSINESS DEDUPLICATION VALIDATION: PASS")
print("Data is ready for valid and rejected separation")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 6. Separate Valid and Rejected Transactions
# MAGIC
# MAGIC ### Purpose
# MAGIC Prepare valid financial transactions and rejected
# MAGIC financial transactions for persistent Silver
# MAGIC and quarantine Delta tables.
# MAGIC
# MAGIC ### Input DataFrames
# MAGIC - df_deduplicated
# MAGIC - df_dq_failed
# MAGIC - df_duplicates
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Prepare valid Silver transactions.
# MAGIC - Add Silver processing metadata.
# MAGIC - Classify financial data quality rejections.
# MAGIC - Classify duplicate transaction rejections.
# MAGIC - Standardize rejection rule identifiers.
# MAGIC - Standardize rejection reasons.
# MAGIC - Combine rejected transactions using unionByName.
# MAGIC - Preserve original financial and ingestion metadata.
# MAGIC - Validate record completeness.
# MAGIC - Validate financial completeness.
# MAGIC
# MAGIC ### Output DataFrames
# MAGIC - df_silver
# MAGIC - df_quarantine
# MAGIC
# MAGIC ### Rejection Categories
# MAGIC - DATA_QUALITY
# MAGIC - DUPLICATE
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Input records: 10,000
# MAGIC - Valid Silver records: 10,000
# MAGIC - DQ-rejected records: 0
# MAGIC - Duplicate rejected records: 0
# MAGIC - Total quarantine records: 0
# MAGIC - Silver GWP: 92,497,348.23 USD
# MAGIC - Quarantine GWP: 0.00 USD
# MAGIC - Unexplained record variance: 0
# MAGIC - Unexplained financial variance: 0.00 USD
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Rejected financial transactions must not be
# MAGIC silently discarded.
# MAGIC
# MAGIC Quarantine records must preserve original
# MAGIC transaction identifiers, financial amounts,
# MAGIC accounting dates, source files and rejection reasons.
# MAGIC
# MAGIC A common quarantine structure supports financial
# MAGIC reconciliation, audit investigations and remediation.
# MAGIC
# MAGIC Null premium amounts must be tracked separately
# MAGIC because their financial impact may be unknown.
# MAGIC
# MAGIC Quarantine access must be governed through
# MAGIC Unity Catalog permissions.
# MAGIC
# MAGIC Persistent Silver and quarantine tables will
# MAGIC be created in the next section.

# COMMAND ----------

# 6. Separate Valid and Rejected Transactions

# ------------------------------------------------
# A. Prepare valid Silver financial transactions
# ------------------------------------------------

df_silver = (

    df_deduplicated

    .withColumn(
        "silver_processing_timestamp",
        F.current_timestamp()
    )

    .withColumn(
        "processing_status",
        F.lit("ACCEPTED")
    )
)

print("PASS | Valid Silver transactions prepared")


# ------------------------------------------------
# B. Prepare financial data quality rejections
# ------------------------------------------------

df_dq_quarantine = (

    df_dq_failed

    .withColumn(
        "rejection_category",
        F.lit("DATA_QUALITY")
    )

    .withColumn(
        "rejection_rule_ids",
        F.col("dq_failed_rules")
    )

    .withColumn(
        "rejection_reasons",
        F.col("dq_failure_reasons")
    )

    .withColumn(
        "rejection_count",
        F.col("dq_failure_count")
    )
)

print("PASS | Financial DQ quarantine prepared")


# ------------------------------------------------
# C. Prepare duplicate transaction rejections
# ------------------------------------------------

df_duplicate_quarantine = (

    df_duplicates

    .withColumn(
        "rejection_category",
        F.lit("DUPLICATE")
    )

    .withColumn(
        "rejection_rule_ids",
        F.array(F.col("duplicate_rule_id"))
    )

    .withColumn(
        "rejection_reasons",
        F.array(F.col("duplicate_reason"))
    )

    .withColumn(
        "rejection_count",
        F.lit(1)
    )
)

print("PASS | Duplicate quarantine prepared")


# ------------------------------------------------
# D. Combine all rejected financial transactions
# ------------------------------------------------

df_quarantine = (

    df_dq_quarantine

    .unionByName(
        df_duplicate_quarantine,
        allowMissingColumns=True
    )

    .withColumn(
        "quarantine_timestamp",
        F.current_timestamp()
    )

    .withColumn(
        "processing_status",
        F.lit("REJECTED")
    )
)

print("PASS | Unified financial quarantine prepared")


# ------------------------------------------------
# E. Validate required quarantine columns
# ------------------------------------------------

quarantine_columns = [

    "rejection_category",
    "rejection_rule_ids",
    "rejection_reasons",
    "rejection_count",
    "quarantine_timestamp",
    "processing_status"
]

for column in quarantine_columns:

    assert column in df_quarantine.columns, \
        f"Missing quarantine column: {column}"

    print(f"PASS | Quarantine column: {column}")


# ------------------------------------------------
# F. Validate original financial attributes
# ------------------------------------------------

for column in df_standardized.columns:

    assert column in df_silver.columns, \
        f"Missing Silver column: {column}"

    assert column in df_quarantine.columns, \
        f"Missing quarantine column: {column}"

print("PASS | Original financial attributes preserved")
print("PASS | Original ingestion metadata preserved")


# ------------------------------------------------
# G. Validate premium data types
# ------------------------------------------------

assert (
    df_silver.schema["premium_amount"]
    .dataType.simpleString()
    == "decimal(18,2)"
)

assert (
    df_quarantine.schema["premium_amount"]
    .dataType.simpleString()
    == "decimal(18,2)"
)

print("PASS | Silver premium type: decimal(18,2)")
print("PASS | Quarantine premium type: decimal(18,2)")


# ------------------------------------------------
# H. Calculate financial metrics
# ------------------------------------------------

silver_metrics = calculate_financial_metrics(
    df_silver
)

quarantine_metrics = calculate_financial_metrics(
    df_quarantine
)

quarantine_null_premiums = (

    df_quarantine

    .filter(F.col("premium_amount").isNull())

    .count()
)


# ------------------------------------------------
# I. Validate processing status
# ------------------------------------------------

invalid_silver_status = (

    df_silver

    .filter(
        F.col("processing_status").isNull() |
        (F.col("processing_status") != "ACCEPTED")
    )

    .count()
)

invalid_quarantine_status = (

    df_quarantine

    .filter(
        F.col("processing_status").isNull() |
        (F.col("processing_status") != "REJECTED")
    )

    .count()
)

assert invalid_silver_status == 0

assert invalid_quarantine_status == 0

print("PASS | Silver processing status")
print("PASS | Quarantine processing status")


# ------------------------------------------------
# J. Validate quarantine rejection completeness
# ------------------------------------------------

invalid_rejection_records = (

    df_quarantine

    .filter(

        F.col("rejection_category").isNull() |

        (~F.col("rejection_category").isin(
            "DATA_QUALITY",
            "DUPLICATE"
        )) |

        F.col("rejection_rule_ids").isNull() |

        F.col("rejection_reasons").isNull() |

        F.col("rejection_count").isNull() |

        (F.col("rejection_count") <= 0) |

        (
            F.size("rejection_rule_ids") !=
            F.col("rejection_count")
        ) |

        (
            F.size("rejection_reasons") !=
            F.col("rejection_count")
        )
    )

    .count()
)

assert invalid_rejection_records == 0

print("PASS | Quarantine rejection details")


# ------------------------------------------------
# K. Validate record completeness
# ------------------------------------------------

accounted_records = (

    silver_metrics["total_records"] +

    quarantine_metrics["total_records"]
)

record_variance = (

    input_metrics["total_records"] -

    accounted_records
)

assert record_variance == 0, \
    "Unexplained record variance"

assert quarantine_metrics["total_records"] == (
    dq_failed_metrics["total_records"] +
    duplicate_metrics["total_records"]
)

print("PASS | All input records accounted for")


# ------------------------------------------------
# L. Validate financial completeness
# ------------------------------------------------

accounted_gwp = (

    silver_metrics["total_gwp"] +

    quarantine_metrics["total_gwp"]
)

gwp_variance = (

    input_metrics["total_gwp"] -

    accounted_gwp
)

assert gwp_variance == Decimal("0.00"), \
    "Unexplained financial variance"

print("PASS | All known financial amounts accounted for")


# ------------------------------------------------
# M. Generate quarantine category summary
# ------------------------------------------------

df_quarantine_summary = (

    df_quarantine

    .groupBy("rejection_category")

    .agg(

        F.count("*")
        .alias("rejected_records"),

        F.coalesce(
            F.sum("premium_amount"),
            F.lit(Decimal("0.00"))
        ).alias("rejected_gwp"),

        F.sum("rejection_count")
        .alias("total_rejection_reasons")
    )
)

display(df_quarantine_summary)


# ------------------------------------------------
# N. Display prepared Silver transactions
# ------------------------------------------------

display(

    df_silver

    .select(
        "source_system",
        "transaction_id",
        "policy_id",
        "transaction_type",
        "accounting_period",
        "premium_amount",
        "dq_status",
        "processing_status",
        "silver_processing_timestamp"
    )

    .limit(10)
)


# ------------------------------------------------
# O. Display prepared quarantine transactions
# ------------------------------------------------

display(

    df_quarantine

    .select(
        "source_system",
        "transaction_id",
        "policy_id",
        "premium_amount",
        "rejection_category",
        "rejection_rule_ids",
        "rejection_reasons",
        "processing_status"
    )

    .limit(10)
)


# ------------------------------------------------
# P. Display final financial separation summary
# ------------------------------------------------

print("==========================================")
print("SILVER AND QUARANTINE PREPARATION SUMMARY")
print("==========================================")

print(f"Input records        : {input_metrics['total_records']}")
print(f"Silver records       : {silver_metrics['total_records']}")
print(f"DQ-rejected records  : {dq_failed_metrics['total_records']}")
print(f"Duplicate records    : {duplicate_metrics['total_records']}")
print(f"Quarantine records   : {quarantine_metrics['total_records']}")
print(f"Accounted records    : {accounted_records}")
print(f"Record variance      : {record_variance}")

print("------------------------------------------")

print(f"Input GWP            : {input_metrics['total_gwp']}")
print(f"Silver GWP           : {silver_metrics['total_gwp']}")
print(f"Quarantine GWP       : {quarantine_metrics['total_gwp']}")
print(f"Accounted GWP        : {accounted_gwp}")
print(f"Unexplained variance : {gwp_variance}")
print(f"Null premium rejects : {quarantine_null_premiums}")

print("------------------------------------------")

print(f"Silver columns       : {len(df_silver.columns)}")
print(f"Quarantine columns   : {len(df_quarantine.columns)}")

print("==========================================")


# ------------------------------------------------
# Q. Validate clean financial baseline
# ------------------------------------------------

assert silver_metrics["total_records"] == EXPECTED_RECORDS

assert silver_metrics["total_gwp"] == EXPECTED_GWP

assert quarantine_metrics["total_records"] == 0

assert quarantine_null_premiums == 0

print("SILVER AND QUARANTINE PREPARATION: PASS")
print("Both DataFrames are ready for Delta persistence")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 7. Persist Silver Using Delta MERGE
# MAGIC
# MAGIC ### Purpose
# MAGIC Persist validated financial transactions and
# MAGIC rejected transaction evidence into governed
# MAGIC Unity Catalog managed Delta tables.
# MAGIC
# MAGIC ### Input DataFrames
# MAGIC - df_silver
# MAGIC - df_quarantine
# MAGIC
# MAGIC ### Target Tables
# MAGIC - insurance_genie.silver.premium_transactions
# MAGIC - insurance_genie.silver.premium_transactions_quarantine
# MAGIC
# MAGIC ### Business Transaction Key
# MAGIC - source_system
# MAGIC - transaction_id
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Validate the input business transaction keys.
# MAGIC - Create managed Delta tables if they do not exist.
# MAGIC - Validate target table schemas.
# MAGIC - Identify financial payload comparison columns.
# MAGIC - Construct a null-safe change detection condition.
# MAGIC - Insert new financial transactions using Delta MERGE.
# MAGIC - Update existing transactions only when the
# MAGIC   business payload has changed.
# MAGIC - Avoid unnecessary updates to unchanged records.
# MAGIC - Persist quarantine records using batch-scoped
# MAGIC   replacement.
# MAGIC - Preserve records belonging to other batches.
# MAGIC - Capture Delta operation metrics.
# MAGIC - Validate target table availability.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Silver transactions inserted: 10,000
# MAGIC - Silver transactions updated: 0
# MAGIC - Quarantine records: 0
# MAGIC - Silver GWP: 92,497,348.23 USD
# MAGIC - Both managed Delta tables available.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Financial transactions must be persisted using
# MAGIC approved business transaction keys.
# MAGIC
# MAGIC Null-safe comparison must be used when
# MAGIC detecting changes in financial attributes.
# MAGIC
# MAGIC Unchanged transactions should not be updated
# MAGIC solely because processing timestamps differ.
# MAGIC
# MAGIC Production updates must follow authoritative
# MAGIC source versions or approved CDC sequencing.
# MAGIC
# MAGIC Quarantine batch replacement assumes the
# MAGIC complete batch is available for reprocessing.
# MAGIC
# MAGIC Silver and quarantine writes are separate
# MAGIC Delta transactions. Production orchestration
# MAGIC must handle partial failures and recovery.
# MAGIC
# MAGIC Financial reconciliation and restart
# MAGIC idempotency will be validated separately.

# COMMAND ----------

# 7. Persist Silver Using Delta MERGE

# ------------------------------------------------
# A. Define persistent target tables
# ------------------------------------------------

SILVER_TABLE = (
    "insurance_genie.silver.premium_transactions"
)

QUARANTINE_TABLE = (
    "insurance_genie.silver.premium_transactions_quarantine"
)

print("Silver target     :", SILVER_TABLE)
print("Quarantine target :", QUARANTINE_TABLE)


# ------------------------------------------------
# B. Validate Silver business transaction keys
# ------------------------------------------------

invalid_keys = (

    df_silver

    .filter(
        F.col("source_system").isNull() |
        F.col("transaction_id").isNull() |
        (F.trim(F.col("source_system")) == "") |
        (F.trim(F.col("transaction_id")) == "")
    )

    .count()
)

assert invalid_keys == 0, \
    "Invalid Silver business transaction keys"

duplicate_keys = (

    df_silver

    .groupBy(*TRANSACTION_KEYS)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert duplicate_keys == 0, \
    "Duplicate Silver business transaction keys"

print("PASS | Silver business transaction keys")


# ------------------------------------------------
# C. Validate selected financial batch
# ------------------------------------------------

for dataframe in [df_silver, df_quarantine]:

    invalid_batch_records = (

        dataframe

        .filter(
            F.col("batch_id").isNull() |
            (F.col("batch_id") != BATCH_ID)
        )

        .count()
    )

    assert invalid_batch_records == 0, \
        "Unexpected financial batch records"

print("PASS | Financial batch scope")


# ------------------------------------------------
# D. Register temporary source views
# ------------------------------------------------

df_silver.createOrReplaceTempView(
    "vw_silver_merge_source"
)

df_quarantine.createOrReplaceTempView(
    "vw_quarantine_write_source"
)

print("PASS | Temporary persistence views registered")


# ------------------------------------------------
# E. Create managed Silver Delta table
# ------------------------------------------------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_TABLE}
    USING DELTA
    AS
    SELECT *
    FROM vw_silver_merge_source
    WHERE 1 = 0
""")

print("PASS | Managed Silver Delta table available")


# ------------------------------------------------
# F. Create managed Quarantine Delta table
# ------------------------------------------------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {QUARANTINE_TABLE}
    USING DELTA
    AS
    SELECT *
    FROM vw_quarantine_write_source
    WHERE 1 = 0
""")

print("PASS | Managed Quarantine Delta table available")


# ------------------------------------------------
# G. Validate target table schemas
# ------------------------------------------------

def validate_target_schema(dataframe, table_name):

    source_schema = {

        field.name: field.dataType.simpleString()

        for field in dataframe.schema.fields
    }

    target_schema = {

        field.name: field.dataType.simpleString()

        for field in spark.table(table_name).schema.fields
    }

    assert source_schema == target_schema, \
        f"Schema mismatch: {table_name}"

    print(f"PASS | Target schema: {table_name}")
    print(f"       Columns: {len(target_schema)}")


validate_target_schema(
    df_silver,
    SILVER_TABLE
)

validate_target_schema(
    df_quarantine,
    QUARANTINE_TABLE
)


# ------------------------------------------------
# H. Define financial payload comparison columns
# ------------------------------------------------

comparison_columns = [

    "policy_id",
    "line_of_business",
    "state",
    "transaction_type",
    "transaction_date",
    "accounting_date",
    "accounting_period",
    "premium_amount",
    "currency_code"
]

for column in comparison_columns:

    assert column in df_silver.columns, \
        f"Missing comparison column: {column}"

print("PASS | Financial comparison columns configured")


# ------------------------------------------------
# I. Construct null-safe change detection
# ------------------------------------------------

change_condition = " OR ".join(

    [
        f"NOT (t.`{column}` <=> s.`{column}`)"

        for column in comparison_columns
    ]
)

print("==========================================")
print("FINANCIAL CHANGE DETECTION CONDITION")
print("==========================================")
print(change_condition)


# ------------------------------------------------
# J. Validate existing target key uniqueness
# ------------------------------------------------

target_duplicate_keys = (

    spark.table(SILVER_TABLE)

    .groupBy(*TRANSACTION_KEYS)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert target_duplicate_keys == 0, \
    "Existing Silver target contains duplicate keys"

print("PASS | Existing target business keys")


# ------------------------------------------------
# K. Execute Silver Delta MERGE
# ------------------------------------------------

print("==========================================")
print("STARTING SILVER DELTA MERGE")
print("==========================================")

merge_result = spark.sql(f"""

    MERGE INTO {SILVER_TABLE} AS t

    USING vw_silver_merge_source AS s

    ON  t.source_system = s.source_system
    AND t.transaction_id = s.transaction_id

    WHEN MATCHED AND (
        {change_condition}
    )

    THEN UPDATE SET *

    WHEN NOT MATCHED

    THEN INSERT *

""")

display(merge_result)

print("PASS | Silver Delta MERGE completed")


# ------------------------------------------------
# L. Capture Delta MERGE operation metrics
# ------------------------------------------------

merge_history = (

    spark.sql(f"""
        DESCRIBE HISTORY {SILVER_TABLE}
    """)

    .filter(F.col("operation") == "MERGE")

    .orderBy(F.col("version").desc())

    .first()
)

assert merge_history is not None, \
    "Delta MERGE history not available"

merge_metrics = merge_history["operationMetrics"]

inserted_records = int(
    merge_metrics.get("numTargetRowsInserted", "0")
)

updated_records = int(
    merge_metrics.get("numTargetRowsUpdated", "0")
)

deleted_records = int(
    merge_metrics.get("numTargetRowsDeleted", "0")
)

print("PASS | Delta MERGE operation metrics captured")


# ------------------------------------------------
# M. Persist quarantine for the selected batch
# ------------------------------------------------

quarantine_predicate = (
    f"batch_id = '{BATCH_ID}'"
)

(

    df_quarantine.write

    .format("delta")

    .mode("overwrite")

    .option(
        "replaceWhere",
        quarantine_predicate
    )

    .saveAsTable(QUARANTINE_TABLE)
)

print("PASS | Batch-scoped quarantine persistence")


# ------------------------------------------------
# N. Read persistent target tables
# ------------------------------------------------

df_persisted_silver = spark.table(
    SILVER_TABLE
)

df_persisted_quarantine = spark.table(
    QUARANTINE_TABLE
)

print("PASS | Persistent Silver table readable")
print("PASS | Persistent Quarantine table readable")


# ------------------------------------------------
# O. Calculate persisted batch financial metrics
# ------------------------------------------------

persisted_silver_metrics = (

    calculate_financial_metrics(

        df_persisted_silver.filter(
            F.col("batch_id") == BATCH_ID
        )
    )
)

persisted_quarantine_metrics = (

    calculate_financial_metrics(

        df_persisted_quarantine.filter(
            F.col("batch_id") == BATCH_ID
        )
    )
)


# ------------------------------------------------
# P. Validate persisted financial totals
# ------------------------------------------------

assert persisted_silver_metrics["total_records"] == (
    silver_metrics["total_records"]
)

assert persisted_silver_metrics["total_gwp"] == (
    silver_metrics["total_gwp"]
)

assert persisted_quarantine_metrics["total_records"] == (
    quarantine_metrics["total_records"]
)

assert persisted_quarantine_metrics["total_gwp"] == (
    quarantine_metrics["total_gwp"]
)

print("PASS | Persisted Silver financial totals")
print("PASS | Persisted Quarantine financial totals")


# ------------------------------------------------
# Q. Display final persistence summary
# ------------------------------------------------

print("==========================================")
print("SILVER DELTA PERSISTENCE SUMMARY")
print("==========================================")

print(f"Batch ID          : {BATCH_ID}")
print(f"Silver table      : {SILVER_TABLE}")
print(f"Quarantine table  : {QUARANTINE_TABLE}")

print("------------------------------------------")

print(f"Inserted records  : {inserted_records}")
print(f"Updated records   : {updated_records}")
print(f"Deleted records   : {deleted_records}")
print(f"MERGE version     : {merge_history['version']}")

print("------------------------------------------")

print(
    "Silver records    :",
    persisted_silver_metrics["total_records"]
)

print(
    "Silver GWP        :",
    persisted_silver_metrics["total_gwp"]
)

print(
    "Quarantine records:",
    persisted_quarantine_metrics["total_records"]
)

print(
    "Quarantine GWP    :",
    persisted_quarantine_metrics["total_gwp"]
)

print("==========================================")
print("SILVER DELTA PERSISTENCE: PASS")
print("Both persistent Delta tables are available")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 8. Validate Persisted Silver Data
# MAGIC
# MAGIC ### Purpose
# MAGIC Independently validate financial transactions
# MAGIC and quarantine evidence persisted in Unity
# MAGIC Catalog managed Delta tables.
# MAGIC
# MAGIC ### Input Tables
# MAGIC - insurance_genie.silver.premium_transactions
# MAGIC - insurance_genie.silver.premium_transactions_quarantine
# MAGIC - insurance_genie.audit.source_financial_control
# MAGIC
# MAGIC ### Validation Logic
# MAGIC - Independently read both persistent Delta tables.
# MAGIC - Validate table format and managed table type.
# MAGIC - Validate persisted table schemas.
# MAGIC - Validate financial decimal precision.
# MAGIC - Validate record counts and unique transactions.
# MAGIC - Validate unique policy counts.
# MAGIC - Compare persisted GWP against source controls.
# MAGIC - Validate composite business key uniqueness.
# MAGIC - Validate financial data quality status.
# MAGIC - Validate accounting periods and premium signs.
# MAGIC - Validate source file and processing metadata.
# MAGIC - Validate quarantine structure and record counts.
# MAGIC - Display Delta table storage details.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Silver records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Silver GWP: 92,497,348.23 USD
# MAGIC - Duplicate business keys: 0
# MAGIC - Invalid financial records: 0
# MAGIC - Invalid metadata records: 0
# MAGIC - Distinct source files: 12
# MAGIC - Quarantine records: 0
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Successful Delta MERGE execution does not
# MAGIC automatically guarantee financial accuracy.
# MAGIC
# MAGIC Post-write validation must independently
# MAGIC read persisted target tables and compare
# MAGIC financial metrics against authoritative
# MAGIC control totals.
# MAGIC
# MAGIC Validation failures should prevent downstream
# MAGIC Gold publication until investigated.
# MAGIC
# MAGIC Aggregate validation does not replace
# MAGIC transaction-level financial reconciliation.
# MAGIC
# MAGIC The next section will perform detailed
# MAGIC Bronze-to-Silver financial reconciliation.

# COMMAND ----------

# 8. Validate Persisted Silver Data

from pyspark.sql import functions as F
from decimal import Decimal


# ------------------------------------------------
# A. Independently read persistent Delta tables
# ------------------------------------------------

df_persisted_silver = spark.table(
    SILVER_TABLE
)

df_persisted_quarantine = spark.table(
    QUARANTINE_TABLE
)

df_persisted_control = spark.table(
    "insurance_genie.audit.source_financial_control"
)

print("PASS | Persistent Silver table readable")
print("PASS | Persistent Quarantine table readable")
print("PASS | Independent source control readable")


# ------------------------------------------------
# B. Validate physical Delta table properties
# ------------------------------------------------

table_details = {}

for table_name in [SILVER_TABLE, QUARANTINE_TABLE]:

    detail = spark.sql(
        f"DESCRIBE DETAIL {table_name}"
    ).first()

    extended = spark.sql(
        f"DESCRIBE TABLE EXTENDED {table_name}"
    )

    table_type = (

        extended

        .filter(F.trim(F.col("col_name")) == "Type")

        .select("data_type")

        .first()
    )

    assert detail["format"].lower() == "delta", \
        f"Invalid table format: {table_name}"

    assert table_type is not None, \
        f"Table type unavailable: {table_name}"

    assert table_type["data_type"].upper() == "MANAGED", \
        f"Expected managed table: {table_name}"

    table_details[table_name] = detail

    print(f"PASS | Delta format: {table_name}")
    print(f"PASS | Managed table: {table_name}")


# ------------------------------------------------
# C. Validate persisted table schemas
# ------------------------------------------------

assert len(df_persisted_silver.columns) == 27, \
    "Unexpected Silver column count"

assert len(df_persisted_quarantine.columns) == 34, \
    "Unexpected Quarantine column count"

for dataframe in [
    df_persisted_silver,
    df_persisted_quarantine
]:

    assert (
        dataframe.schema["premium_amount"]
        .dataType.simpleString()
        == "decimal(18,2)"
    ), "Invalid premium data type"

    assert (
        dataframe.schema["transaction_date"]
        .dataType.simpleString()
        == "date"
    ), "Invalid transaction date type"

    assert (
        dataframe.schema["accounting_date"]
        .dataType.simpleString()
        == "date"
    ), "Invalid accounting date type"

print("PASS | Silver columns: 27")
print("PASS | Quarantine columns: 34")
print("PASS | Premium data type: decimal(18,2)")
print("PASS | Financial date data types")


# ------------------------------------------------
# D. Select the current financial batch
# ------------------------------------------------

df_silver_batch = (

    df_persisted_silver

    .filter(F.col("batch_id") == BATCH_ID)
)

df_quarantine_batch = (

    df_persisted_quarantine

    .filter(F.col("batch_id") == BATCH_ID)
)

df_control_batch = (

    df_persisted_control

    .filter(
        (F.col("batch_id") == BATCH_ID) &
        (F.col("currency_code") == "USD")
    )
)

assert df_control_batch.count() == 1, \
    "Expected exactly one financial control record"

source_control = df_control_batch.first()

print("PASS | Selected financial batch")
print("PASS | Independent financial control available")


# ------------------------------------------------
# E. Calculate actual persisted financial metrics
# ------------------------------------------------

silver_validation = (

    df_silver_batch

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(
            "source_system",
            "transaction_id"
        ).alias("unique_transactions"),

        F.countDistinct("policy_id")
        .alias("unique_policies"),

        F.coalesce(
            F.sum("premium_amount"),
            F.lit(Decimal("0.00"))
        ).alias("total_gwp"),

        F.countDistinct("source_file_path")
        .alias("distinct_source_files"),

        F.min("transaction_date")
        .alias("min_transaction_date"),

        F.max("transaction_date")
        .alias("max_transaction_date")
    )

    .first()
)


# ------------------------------------------------
# F. Compare persisted data with source controls
# ------------------------------------------------

control_columns = [

    "total_records",
    "unique_transactions",
    "unique_policies",
    "total_gwp",
    "min_transaction_date",
    "max_transaction_date"
]

for column in control_columns:

    actual_value = silver_validation[column]

    expected_value = source_control[column]

    assert actual_value == expected_value, \
        f"Financial control mismatch: {column}"

    print(f"PASS | {column}: {actual_value}")


assert silver_validation["distinct_source_files"] == 12

print("PASS | Distinct source files: 12")


# ------------------------------------------------
# G. Validate business transaction keys
# ------------------------------------------------

invalid_business_keys = (

    df_persisted_silver

    .filter(

        F.col("source_system").isNull() |

        F.col("transaction_id").isNull() |

        (F.trim("source_system") == "") |

        (F.trim("transaction_id") == "")
    )

    .count()
)

duplicate_business_keys = (

    df_persisted_silver

    .groupBy(
        "source_system",
        "transaction_id"
    )

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert invalid_business_keys == 0

assert duplicate_business_keys == 0

print("PASS | Invalid business keys: 0")
print("PASS | Duplicate business keys: 0")


# ------------------------------------------------
# H. Validate persisted DQ and processing status
# ------------------------------------------------

invalid_status_records = (

    df_silver_batch

    .filter(

        F.col("dq_status").isNull() |

        (F.col("dq_status") != "PASS") |

        F.col("dq_failure_count").isNull() |

        (F.col("dq_failure_count") != 0) |

        F.col("processing_status").isNull() |

        (F.col("processing_status") != "ACCEPTED")
    )

    .count()
)

assert invalid_status_records == 0, \
    "Invalid Silver processing status"

print("PASS | Financial DQ status")
print("PASS | Silver processing status")


# ------------------------------------------------
# I. Validate persisted financial business rules
# ------------------------------------------------

invalid_financial_records = (

    df_silver_batch

    .filter(

        F.col("premium_amount").isNull() |

        F.col("accounting_date").isNull() |

        F.col("accounting_period").isNull() |

        F.col("currency_code").isNull() |

        (F.col("currency_code") != "USD") |

        F.col("transaction_type").isNull() |

        (~F.col("transaction_type").isin(
            "NEW_BUSINESS",
            "RENEWAL",
            "ENDORSEMENT",
            "CANCELLATION"
        )) |

        (
            F.col("accounting_period") !=
            F.date_format(
                F.col("accounting_date"),
                "yyyy-MM"
            )
        ) |

        (
            F.col("transaction_type").isin(
                "NEW_BUSINESS",
                "RENEWAL"
            ) &
            (F.col("premium_amount") <= 0)
        ) |

        (
            (F.col("transaction_type") == "CANCELLATION") &
            (F.col("premium_amount") >= 0)
        ) |

        (
            (F.col("transaction_type") == "ENDORSEMENT") &
            (F.col("premium_amount") == 0)
        )
    )

    .count()
)

assert invalid_financial_records == 0, \
    "Persisted financial business rule violations"

print("PASS | Persisted financial business rules")


# ------------------------------------------------
# J. Validate source and processing metadata
# ------------------------------------------------

invalid_metadata_records = (

    df_silver_batch

    .filter(

        F.col("source_file_path").isNull() |

        (F.trim("source_file_path") == "") |

        F.col("source_file_name").isNull() |

        (F.trim("source_file_name") == "") |

        F.col("source_file_size").isNull() |

        (F.col("source_file_size") <= 0) |

        F.col("source_file_modification_time").isNull() |

        F.col("bronze_ingestion_timestamp").isNull() |

        F.col("silver_processing_timestamp").isNull() |

        F.col("ingestion_method").isNull() |

        (
            F.col("silver_processing_timestamp") <
            F.col("bronze_ingestion_timestamp")
        )
    )

    .count()
)

assert invalid_metadata_records == 0, \
    "Missing or invalid processing metadata"

print("PASS | Source file metadata")
print("PASS | Bronze ingestion metadata")
print("PASS | Silver processing metadata")


# ------------------------------------------------
# K. Validate persisted quarantine data
# ------------------------------------------------

quarantine_validation = (

    df_quarantine_batch

    .agg(

        F.count("*")
        .alias("total_records"),

        F.coalesce(
            F.sum("premium_amount"),
            F.lit(Decimal("0.00"))
        ).alias("total_gwp")
    )

    .first()
)

required_quarantine_columns = [

    "rejection_category",
    "rejection_rule_ids",
    "rejection_reasons",
    "rejection_count",
    "quarantine_timestamp",
    "processing_status"
]

for column in required_quarantine_columns:

    assert column in df_persisted_quarantine.columns, \
        f"Missing quarantine column: {column}"

assert quarantine_validation["total_records"] == 0

assert quarantine_validation["total_gwp"] == Decimal("0.00")

print("PASS | Quarantine schema")
print("PASS | Quarantine records: 0")
print("PASS | Quarantine GWP: 0.00")


# ------------------------------------------------
# L. Display financial results by source system
# ------------------------------------------------

df_silver_source_summary = (

    df_silver_batch

    .groupBy("source_system")

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct("transaction_id")
        .alias("unique_transactions"),

        F.sum("premium_amount")
        .alias("total_gwp"),

        F.countDistinct("source_file_path")
        .alias("source_files")
    )

    .orderBy("source_system")
)

display(df_silver_source_summary)


# ------------------------------------------------
# M. Display Delta physical storage details
# ------------------------------------------------

for table_name, detail in table_details.items():

    print("==========================================")
    print("DELTA TABLE DETAILS")
    print("==========================================")

    print(f"Table name    : {table_name}")
    print(f"Format        : {detail['format']}")
    print(f"Delta files   : {detail['numFiles']}")
    print(f"Size in bytes : {detail['sizeInBytes']}")


# ------------------------------------------------
# N. Display final persisted Silver summary
# ------------------------------------------------

print("==========================================")
print("PERSISTED SILVER DATA VALIDATION SUMMARY")
print("==========================================")

print(f"Batch ID             : {BATCH_ID}")
print(f"Silver records       : {silver_validation['total_records']}")
print(f"Unique transactions  : {silver_validation['unique_transactions']}")
print(f"Unique policies      : {silver_validation['unique_policies']}")
print(f"Silver GWP           : {silver_validation['total_gwp']}")
print(f"Distinct source files: {silver_validation['distinct_source_files']}")

print("------------------------------------------")

print(f"Invalid business keys: {invalid_business_keys}")
print(f"Duplicate keys       : {duplicate_business_keys}")
print(f"Invalid DQ status    : {invalid_status_records}")
print(f"Invalid financials   : {invalid_financial_records}")
print(f"Invalid metadata     : {invalid_metadata_records}")

print("------------------------------------------")

print(f"Quarantine records   : {quarantine_validation['total_records']}")
print(f"Quarantine GWP       : {quarantine_validation['total_gwp']}")
print(f"Silver columns       : {len(df_persisted_silver.columns)}")
print(f"Quarantine columns   : {len(df_persisted_quarantine.columns)}")

print("==========================================")
print("PERSISTED SILVER DATA VALIDATION: PASS")
print("Silver data is ready for financial reconciliation")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 9. Perform Bronze-to-Silver Financial Reconciliation
# MAGIC
# MAGIC ### Purpose
# MAGIC Perform automated financial reconciliation between
# MAGIC persistent Bronze and Silver Delta tables while
# MAGIC accounting for rejected financial transactions
# MAGIC stored in quarantine.
# MAGIC
# MAGIC ### Input Tables
# MAGIC - insurance_genie.bronze.premium_transactions
# MAGIC - insurance_genie.silver.premium_transactions
# MAGIC - insurance_genie.silver.premium_transactions_quarantine
# MAGIC
# MAGIC ### Business Transaction Key
# MAGIC - source_system
# MAGIC - transaction_id
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Independently read persistent financial tables.
# MAGIC - Select the current financial batch.
# MAGIC - Calculate record counts and GWP by source system.
# MAGIC - Account for rejected financial transactions.
# MAGIC - Identify missing and unexpected transactions.
# MAGIC - Compare transaction-level premium amounts.
# MAGIC - Compare accounting periods.
# MAGIC - Compare other financial business attributes.
# MAGIC - Calculate net and absolute financial variance.
# MAGIC - Validate financial completeness.
# MAGIC - Generate reconciliation summary and exceptions.
# MAGIC
# MAGIC ### Output DataFrames
# MAGIC - df_bronze_silver_summary
# MAGIC - df_bronze_silver_comparison
# MAGIC - df_bronze_silver_exceptions
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Bronze records: 10,000
# MAGIC - Silver records: 10,000
# MAGIC - Quarantine records: 0
# MAGIC - Matched transactions: 10,000
# MAGIC - Bronze GWP: 92,497,348.23 USD
# MAGIC - Silver GWP: 92,497,348.23 USD
# MAGIC - Quarantine GWP: 0.00 USD
# MAGIC - Missing transactions: 0
# MAGIC - Unexpected transactions: 0
# MAGIC - Premium mismatches: 0
# MAGIC - Accounting period mismatches: 0
# MAGIC - Financial attribute mismatches: 0
# MAGIC - Net financial variance: 0.00 USD
# MAGIC - Absolute financial variance: 0.00 USD
# MAGIC - Failed source systems: 0
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Aggregate financial reconciliation alone cannot
# MAGIC identify offsetting transaction-level errors.
# MAGIC
# MAGIC Financial reconciliation must include both
# MAGIC aggregate and transaction-level comparisons.
# MAGIC
# MAGIC Quarantined financial records must be accounted
# MAGIC for separately from unexplained data loss.
# MAGIC
# MAGIC Null premium amounts must be tracked separately
# MAGIC because their actual financial impact is unknown.
# MAGIC
# MAGIC This transaction-level comparison assumes unique
# MAGIC business keys among accepted transactions.
# MAGIC
# MAGIC Duplicate and rejected Bronze records must be
# MAGIC accounted for before comparing accepted records.
# MAGIC
# MAGIC The current execution validates the clean
# MAGIC financial baseline. Negative scenarios will
# MAGIC be tested separately.
# MAGIC
# MAGIC These deterministic reconciliation results will
# MAGIC serve as independent benchmarks for Databricks
# MAGIC Genie-generated financial answers.

# COMMAND ----------

# 9. Perform Bronze-to-Silver Financial Reconciliation

from pyspark.sql import functions as F
from decimal import Decimal


# ------------------------------------------------
# A. Read persistent financial tables
# ------------------------------------------------

df_recon_bronze = (

    spark.table(
        "insurance_genie.bronze.premium_transactions"
    )

    .filter(F.col("batch_id") == BATCH_ID)
)

df_recon_silver = (

    spark.table(SILVER_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

df_recon_quarantine = (

    spark.table(QUARANTINE_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

print("PASS | Persistent Bronze data available")
print("PASS | Persistent Silver data available")
print("PASS | Persistent Quarantine data available")


# ------------------------------------------------
# B. Calculate financial metrics by source system
# ------------------------------------------------

def summarize_reconciliation_stage(dataframe, stage):

    return (

        dataframe

        .groupBy("source_system")

        .agg(

            F.count("*")
            .alias(f"{stage}_records"),

            F.coalesce(
                F.sum("premium_amount"),
                F.lit(Decimal("0.00"))
            ).alias(f"{stage}_gwp"),

            F.count(
                F.when(
                    F.col("premium_amount").isNull(),
                    1
                )
            ).alias(f"{stage}_null_premiums")
        )
    )


df_bronze_summary = summarize_reconciliation_stage(
    df_recon_bronze,
    "bronze"
)

df_silver_summary = summarize_reconciliation_stage(
    df_recon_silver,
    "silver"
)

df_quarantine_recon_summary = summarize_reconciliation_stage(
    df_recon_quarantine,
    "quarantine"
)


# ------------------------------------------------
# C. Generate source-level reconciliation summary
# ------------------------------------------------

df_bronze_silver_summary = (

    df_bronze_summary

    .join(
        df_silver_summary,
        "source_system",
        "full_outer"
    )

    .join(
        df_quarantine_recon_summary,
        "source_system",
        "full_outer"
    )

    .fillna(0)

    .withColumn(
        "accounted_records",
        F.col("silver_records") +
        F.col("quarantine_records")
    )

    .withColumn(
        "record_variance",
        F.col("bronze_records") -
        F.col("accounted_records")
    )

    .withColumn(
        "accounted_gwp",
        F.col("silver_gwp") +
        F.col("quarantine_gwp")
    )

    .withColumn(
        "unexplained_gwp_variance",
        F.col("bronze_gwp") -
        F.col("accounted_gwp")
    )

    .withColumn(
        "reconciliation_status",

        F.when(

            (F.col("record_variance") == 0) &

            (F.col("unexplained_gwp_variance") == 0) &

            (F.col("bronze_null_premiums") == 0) &

            (F.col("silver_null_premiums") == 0) &

            (F.col("quarantine_null_premiums") == 0),

            F.lit("PASS")

        ).otherwise(F.lit("FAIL"))
    )

    .orderBy("source_system")
)

display(df_bronze_silver_summary)


# ------------------------------------------------
# D. Identify accepted Bronze record population
# ------------------------------------------------

# Use EXCEPT ALL to subtract rejected record
# occurrences without collapsing duplicate evidence.

bronze_columns = df_recon_bronze.columns

df_accepted_bronze = (

    df_recon_bronze.select(*bronze_columns)

    .exceptAll(

        df_recon_quarantine.select(*bronze_columns)
    )
)

# Validate that quarantine contains only records
# attributable to the original Bronze population.

unattributed_quarantine = (

    df_recon_quarantine.select(*bronze_columns)

    .exceptAll(

        df_recon_bronze.select(*bronze_columns)
    )

    .count()
)

assert unattributed_quarantine == 0, \
    "Quarantine contains unattributed Bronze records"

print("PASS | Quarantine record attribution")


# ------------------------------------------------
# E. Validate transaction comparison keys
# ------------------------------------------------

for stage, dataframe in [

    ("Accepted Bronze", df_accepted_bronze),

    ("Silver", df_recon_silver)

]:

    invalid_keys = (

        dataframe

        .filter(

            F.col("source_system").isNull() |

            F.col("transaction_id").isNull() |

            (F.trim("source_system") == "") |

            (F.trim("transaction_id") == "")
        )

        .count()
    )

    duplicate_keys = (

        dataframe

        .groupBy(
            "source_system",
            "transaction_id"
        )

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    assert invalid_keys == 0, \
        f"Invalid comparison keys: {stage}"

    assert duplicate_keys == 0, \
        f"Duplicate comparison keys: {stage}"

    print(f"PASS | Unique transaction keys: {stage}")


# ------------------------------------------------
# F. Perform full outer transaction comparison
# ------------------------------------------------

b = (

    df_accepted_bronze

    .withColumn("bronze_present", F.lit(1))

    .alias("b")
)

s = (

    df_recon_silver

    .withColumn("silver_present", F.lit(1))

    .alias("s")
)

df_transaction_join = (

    b.join(

        s,

        (
            F.col("b.source_system") ==
            F.col("s.source_system")
        ) &

        (
            F.col("b.transaction_id") ==
            F.col("s.transaction_id")
        ),

        "full_outer"
    )
)


# ------------------------------------------------
# G. Define financial attribute comparison
# ------------------------------------------------

attribute_columns = [

    "policy_id",
    "line_of_business",
    "state",
    "transaction_type",
    "transaction_date",
    "accounting_date",
    "currency_code"
]

attribute_mismatch = F.lit(False)

for column in attribute_columns:

    attribute_mismatch = (

        attribute_mismatch |

        ~F.col(f"b.{column}").eqNullSafe(
            F.col(f"s.{column}")
        )
    )

both_present = (

    F.col("b.bronze_present").isNotNull() &

    F.col("s.silver_present").isNotNull()
)


# ------------------------------------------------
# H. Generate transaction-level comparison
# ------------------------------------------------

df_bronze_silver_comparison = (

    df_transaction_join

    .select(

        F.coalesce(
            F.col("b.source_system"),
            F.col("s.source_system")
        ).alias("source_system"),

        F.coalesce(
            F.col("b.transaction_id"),
            F.col("s.transaction_id")
        ).alias("transaction_id"),

        F.col("b.policy_id")
        .alias("bronze_policy_id"),

        F.col("s.policy_id")
        .alias("silver_policy_id"),

        F.col("b.premium_amount")
        .alias("bronze_premium"),

        F.col("s.premium_amount")
        .alias("silver_premium"),

        F.col("b.accounting_period")
        .alias("bronze_accounting_period"),

        F.col("s.accounting_period")
        .alias("silver_accounting_period"),

        F.col("b.source_file_path")
        .alias("bronze_source_file"),

        F.col("s.source_file_path")
        .alias("silver_source_file"),

        F.col("s.silver_processing_timestamp"),

        F.col("b.bronze_present"),

        F.col("s.silver_present"),

        F.when(

            both_present &

            ~F.col("b.premium_amount").eqNullSafe(
                F.col("s.premium_amount")
            ),

            1

        ).otherwise(0).alias("premium_mismatch"),

        F.when(

            both_present &

            ~F.col("b.accounting_period").eqNullSafe(
                F.col("s.accounting_period")
            ),

            1

        ).otherwise(0).alias("period_mismatch"),

        F.when(

            both_present & attribute_mismatch,

            1

        ).otherwise(0).alias("attribute_mismatch")
    )

    .withColumn(

        "premium_variance",

        F.coalesce(
            F.col("bronze_premium"),
            F.lit(Decimal("0.00"))
        ) -

        F.coalesce(
            F.col("silver_premium"),
            F.lit(Decimal("0.00"))
        )
    )

    .withColumn(

        "absolute_premium_variance",

        F.abs("premium_variance")
    )

    .withColumn(

        "reconciliation_status",

        F.when(

            F.col("bronze_present").isNull(),

            "UNEXPECTED_IN_SILVER"

        ).when(

            F.col("silver_present").isNull(),

            "MISSING_IN_SILVER"

        ).when(

            F.col("premium_mismatch") == 1,

            "PREMIUM_MISMATCH"

        ).when(

            F.col("period_mismatch") == 1,

            "ACCOUNTING_PERIOD_MISMATCH"

        ).when(

            F.col("attribute_mismatch") == 1,

            "FINANCIAL_ATTRIBUTE_MISMATCH"

        ).otherwise("MATCHED")
    )
)

print("PASS | Transaction comparison generated")


# ------------------------------------------------
# I. Generate financial reconciliation exceptions
# ------------------------------------------------

df_bronze_silver_exceptions = (

    df_bronze_silver_comparison

    .filter(
        F.col("reconciliation_status") != "MATCHED"
    )
)

display(df_bronze_silver_exceptions)


# ------------------------------------------------
# J. Calculate transaction-level metrics
# ------------------------------------------------

transaction_metrics = (

    df_bronze_silver_comparison

    .agg(

        F.count(
            F.when(
                F.col("reconciliation_status") == "MATCHED",
                1
            )
        ).alias("matched_transactions"),

        F.count(
            F.when(
                F.col("reconciliation_status") ==
                "MISSING_IN_SILVER",
                1
            )
        ).alias("missing_transactions"),

        F.count(
            F.when(
                F.col("reconciliation_status") ==
                "UNEXPECTED_IN_SILVER",
                1
            )
        ).alias("unexpected_transactions"),

        F.sum("premium_mismatch")
        .alias("premium_mismatches"),

        F.sum("period_mismatch")
        .alias("period_mismatches"),

        F.sum("attribute_mismatch")
        .alias("attribute_mismatches"),

        F.coalesce(
            F.sum("premium_variance"),
            F.lit(Decimal("0.00"))
        ).alias("net_premium_variance"),

        F.coalesce(
            F.sum("absolute_premium_variance"),
            F.lit(Decimal("0.00"))
        ).alias("absolute_premium_variance")
    )

    .first()
)

exception_count = df_bronze_silver_exceptions.count()


# ------------------------------------------------
# K. Calculate aggregate reconciliation metrics
# ------------------------------------------------

aggregate_metrics = (

    df_bronze_silver_summary

    .agg(

        F.sum("bronze_records")
        .alias("bronze_records"),

        F.sum("silver_records")
        .alias("silver_records"),

        F.sum("quarantine_records")
        .alias("quarantine_records"),

        F.sum("bronze_gwp")
        .alias("bronze_gwp"),

        F.sum("silver_gwp")
        .alias("silver_gwp"),

        F.sum("quarantine_gwp")
        .alias("quarantine_gwp"),

        F.sum("record_variance")
        .alias("record_variance"),

        F.sum("unexplained_gwp_variance")
        .alias("unexplained_gwp_variance")
    )

    .first()
)

failed_source_systems = (

    df_bronze_silver_summary

    .filter(
        F.col("reconciliation_status") != "PASS"
    )

    .count()
)


# ------------------------------------------------
# L. Display final reconciliation summary
# ------------------------------------------------

print("==========================================")
print("BRONZE-TO-SILVER RECONCILIATION SUMMARY")
print("==========================================")

print(f"Batch ID               : {BATCH_ID}")

print("------------------------------------------")

print(f"Bronze records         : {aggregate_metrics['bronze_records']}")
print(f"Silver records         : {aggregate_metrics['silver_records']}")
print(f"Quarantine records     : {aggregate_metrics['quarantine_records']}")
print(f"Record variance        : {aggregate_metrics['record_variance']}")

print("------------------------------------------")

print(f"Bronze GWP             : {aggregate_metrics['bronze_gwp']}")
print(f"Silver GWP             : {aggregate_metrics['silver_gwp']}")
print(f"Quarantine GWP         : {aggregate_metrics['quarantine_gwp']}")
print(f"Unexplained variance   : {aggregate_metrics['unexplained_gwp_variance']}")

print("------------------------------------------")

print(f"Matched transactions   : {transaction_metrics['matched_transactions']}")
print(f"Missing transactions   : {transaction_metrics['missing_transactions']}")
print(f"Unexpected transactions: {transaction_metrics['unexpected_transactions']}")
print(f"Premium mismatches     : {transaction_metrics['premium_mismatches']}")
print(f"Period mismatches      : {transaction_metrics['period_mismatches']}")
print(f"Attribute mismatches   : {transaction_metrics['attribute_mismatches']}")

print("------------------------------------------")

print(f"Net premium variance   : {transaction_metrics['net_premium_variance']}")
print(f"Absolute variance      : {transaction_metrics['absolute_premium_variance']}")
print(f"Exception count        : {exception_count}")
print(f"Failed source systems  : {failed_source_systems}")

print("==========================================")


# ------------------------------------------------
# M. Validate clean financial baseline
# ------------------------------------------------

assert aggregate_metrics["bronze_records"] == EXPECTED_RECORDS

assert aggregate_metrics["silver_records"] == EXPECTED_RECORDS

assert aggregate_metrics["bronze_gwp"] == EXPECTED_GWP

assert aggregate_metrics["silver_gwp"] == EXPECTED_GWP

assert aggregate_metrics["quarantine_records"] == 0

assert aggregate_metrics["record_variance"] == 0

assert aggregate_metrics["unexplained_gwp_variance"] == Decimal("0.00")

assert transaction_metrics["matched_transactions"] == EXPECTED_RECORDS

assert transaction_metrics["missing_transactions"] == 0

assert transaction_metrics["unexpected_transactions"] == 0

assert transaction_metrics["premium_mismatches"] == 0

assert transaction_metrics["period_mismatches"] == 0

assert transaction_metrics["attribute_mismatches"] == 0

assert transaction_metrics["absolute_premium_variance"] == Decimal("0.00")

assert exception_count == 0

assert failed_source_systems == 0

print("BRONZE-TO-SILVER RECONCILIATION: PASS")
print("All financial transactions reconciled")
print("No unexplained financial discrepancies")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 10. Validate MERGE Idempotency
# MAGIC
# MAGIC ### Purpose
# MAGIC Validate that reprocessing the same financial batch
# MAGIC does not introduce duplicate transactions,
# MAGIC unnecessary updates or financial inflation.
# MAGIC
# MAGIC ### Input
# MAGIC - Original validated Silver MERGE source
# MAGIC - insurance_genie.silver.premium_transactions
# MAGIC - insurance_genie.silver.premium_transactions_quarantine
# MAGIC
# MAGIC ### Business Transaction Key
# MAGIC - source_system
# MAGIC - transaction_id
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Capture the existing Silver Delta table version.
# MAGIC - Capture pre-MERGE record counts and financial totals.
# MAGIC - Re-execute the original conditional Delta MERGE.
# MAGIC - Capture inserted, updated and deleted record metrics.
# MAGIC - Independently read the persistent Silver table.
# MAGIC - Validate record counts and unique transaction keys.
# MAGIC - Validate financial totals.
# MAGIC - Compare the before and after Silver snapshots.
# MAGIC - Confirm that unchanged transactions remain unchanged.
# MAGIC - Validate the quarantine population.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Inserted records: 0
# MAGIC - Updated records: 0
# MAGIC - Deleted records: 0
# MAGIC - Additional records: 0
# MAGIC - Duplicate business keys: 0
# MAGIC - Final Silver records: 10,000
# MAGIC - Final Silver GWP: 92,497,348.23 USD
# MAGIC - Financial variance: 0.00 USD
# MAGIC - Changed Silver record occurrences: 0
# MAGIC - Quarantine records: 0
# MAGIC
# MAGIC ### Production Consideration
# MAGIC An idempotent pipeline can safely reprocess the same
# MAGIC input without changing the intended business result.
# MAGIC
# MAGIC Conditional MERGE logic prevents unnecessary updates
# MAGIC when financial attributes have not changed.
# MAGIC
# MAGIC Processing timestamps must not independently trigger
# MAGIC updates to otherwise unchanged financial records.
# MAGIC
# MAGIC Delta table version advancement alone does not
# MAGIC indicate that business data has changed.
# MAGIC
# MAGIC This test validates the Silver MERGE operation.
# MAGIC Full pipeline restart and recovery testing must also
# MAGIC cover ingestion, quarantine and orchestration.

# COMMAND ----------

# 10. Validate MERGE Idempotency

from pyspark.sql import functions as F
from decimal import Decimal


# ------------------------------------------------
# A. Capture original Silver Delta version
# ------------------------------------------------

idempotency_before_version = (

    spark.sql(
        f"DESCRIBE HISTORY {SILVER_TABLE}"
    )

    .agg(F.max("version").alias("version"))

    .first()["version"]
)

df_idempotency_before = (

    spark.read

    .format("delta")

    .option(
        "versionAsOf",
        idempotency_before_version
    )

    .table(SILVER_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)


# ------------------------------------------------
# B. Capture original financial metrics
# ------------------------------------------------

idempotency_before = (

    df_idempotency_before

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(
            "source_system",
            "transaction_id"
        ).alias("unique_transactions"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )

    .first()
)

assert idempotency_before["total_records"] == 10000

assert idempotency_before["unique_transactions"] == 10000

assert idempotency_before["total_gwp"] == Decimal(
    "92497348.23"
)

print("==========================================")
print("PRE-MERGE IDEMPOTENCY BASELINE")
print("==========================================")

print(f"Delta version       : {idempotency_before_version}")
print(f"Original records    : {idempotency_before['total_records']}")
print(f"Unique transactions : {idempotency_before['unique_transactions']}")
print(f"Original GWP        : {idempotency_before['total_gwp']}")

print("==========================================")
print("PRE-MERGE BASELINE: PASS")
print("Ready to replay original Silver MERGE")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 10.1 Replay Original Conditional MERGE
# MAGIC
# MAGIC ### Purpose
# MAGIC Re-execute the original conditional Silver Delta
# MAGIC MERGE using the same validated financial batch
# MAGIC to demonstrate idempotent financial processing.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Reuse the original validated MERGE source.
# MAGIC - Reuse the original business transaction keys.
# MAGIC - Reuse the original financial change detection condition.
# MAGIC - Insert only previously unseen transactions.
# MAGIC - Update only transactions with changed financial attributes.
# MAGIC - Leave unchanged transactions untouched.
# MAGIC - Capture MERGE execution metrics.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Affected records: 0
# MAGIC - Inserted records: 0
# MAGIC - Updated records: 0
# MAGIC - Deleted records: 0
# MAGIC - Existing financial transactions remain unchanged.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Financial pipelines must support safe reprocessing
# MAGIC following job failures, retries and manual restarts.
# MAGIC
# MAGIC An unconditional MERGE update can cause unnecessary
# MAGIC file rewrites, processing timestamp changes,
# MAGIC additional compute consumption and misleading
# MAGIC downstream change data feed events.
# MAGIC
# MAGIC Conditional MERGE prevents unnecessary updates
# MAGIC when business attributes remain unchanged.
# MAGIC
# MAGIC This activity validates the MERGE operation.
# MAGIC The subsequent activity independently validates
# MAGIC the persisted financial results using Delta
# MAGIC Time Travel.

# COMMAND ----------

# 10.1 Replay Original Conditional MERGE

# ------------------------------------------------
# A. Display replay configuration
# ------------------------------------------------

print("==========================================")
print("REPLAYING ORIGINAL SILVER DELTA MERGE")
print("==========================================")

print(f"Batch ID          : {BATCH_ID}")
print(f"Target table      : {SILVER_TABLE}")
print(f"Pre-MERGE version : {idempotency_before_version}")

print("==========================================")


# ------------------------------------------------
# B. Register original validated MERGE source
# ------------------------------------------------

df_silver.createOrReplaceTempView(
    "vw_silver_merge_source"
)

print("PASS | Original MERGE source registered")


# ------------------------------------------------
# C. Validate replay source
# ------------------------------------------------

replay_source_metrics = (

    df_silver

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(
            "source_system",
            "transaction_id"
        ).alias("unique_transactions"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )

    .first()
)

assert replay_source_metrics["total_records"] == 10000

assert replay_source_metrics["unique_transactions"] == 10000

assert replay_source_metrics["total_gwp"] == Decimal(
    "92497348.23"
)

assert df_silver.filter(
    F.col("batch_id").isNull() |
    (F.col("batch_id") != BATCH_ID)
).count() == 0, "Unexpected replay batch"

print("PASS | Replay source record count")
print("PASS | Replay source transaction uniqueness")
print("PASS | Replay source financial totals")
print("PASS | Replay source batch scope")


# ------------------------------------------------
# D. Reuse original financial change condition
# ------------------------------------------------

print("==========================================")
print("FINANCIAL CHANGE DETECTION CONDITION")
print("==========================================")

print(change_condition)


# ------------------------------------------------
# E. Execute original conditional Silver MERGE
# ------------------------------------------------

print("==========================================")
print("STARTING SILVER DELTA MERGE REPLAY")
print("==========================================")

merge_result = spark.sql(f"""

    MERGE INTO {SILVER_TABLE} AS t

    USING vw_silver_merge_source AS s

    ON  t.source_system = s.source_system
    AND t.transaction_id = s.transaction_id

    WHEN MATCHED AND (
        {change_condition}
    )

    THEN UPDATE SET *

    WHEN NOT MATCHED

    THEN INSERT *

""")


# ------------------------------------------------
# F. Validate replay execution metrics
# ------------------------------------------------

replay_metrics = merge_result.first()

assert replay_metrics["num_affected_rows"] == 0, \
    "Unexpected affected records"

assert replay_metrics["num_inserted_rows"] == 0, \
    "Unexpected inserted records"

assert replay_metrics["num_updated_rows"] == 0, \
    "Unexpected updated records"

assert replay_metrics["num_deleted_rows"] == 0, \
    "Unexpected deleted records"


# ------------------------------------------------
# G. Display MERGE replay summary
# ------------------------------------------------

print("==========================================")
print("SILVER MERGE REPLAY SUMMARY")
print("==========================================")

print(
    "Affected records :",
    replay_metrics["num_affected_rows"]
)

print(
    "Inserted records :",
    replay_metrics["num_inserted_rows"]
)

print(
    "Updated records  :",
    replay_metrics["num_updated_rows"]
)

print(
    "Deleted records  :",
    replay_metrics["num_deleted_rows"]
)

print("==========================================")
print("CONDITIONAL MERGE REPLAY: PASS")
print("No financial transactions modified")
print("Ready for final idempotency validation")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 10.2 Validate MERGE Idempotency Results
# MAGIC
# MAGIC ### Purpose
# MAGIC Independently validate that replaying the original
# MAGIC financial batch has not changed the persisted
# MAGIC Silver financial transactions.
# MAGIC
# MAGIC ### Input
# MAGIC - Original Silver Delta snapshot (version 1)
# MAGIC - Latest persisted Silver Delta snapshot
# MAGIC - Conditional MERGE replay execution metrics
# MAGIC - Persistent Silver quarantine table
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Retrieve the latest Delta table version.
# MAGIC - Read the latest persistent Silver snapshot.
# MAGIC - Validate record counts and transaction uniqueness.
# MAGIC - Validate financial premium totals.
# MAGIC - Compare historical and current Silver records
# MAGIC   using bidirectional EXCEPT ALL.
# MAGIC - Validate all Silver columns, including metadata.
# MAGIC - Validate the persistent quarantine population.
# MAGIC - Inspect Delta operation history.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Inserted records: 0
# MAGIC - Updated records: 0
# MAGIC - Deleted records: 0
# MAGIC - Additional records: 0
# MAGIC - Duplicate transactions: 0
# MAGIC - Before-minus-after records: 0
# MAGIC - After-minus-before records: 0
# MAGIC - Final Silver records: 10,000
# MAGIC - Final Silver GWP: 92,497,348.23 USD
# MAGIC - Financial variance: 0.00 USD
# MAGIC - Quarantine records: 0
# MAGIC
# MAGIC ### Production Consideration
# MAGIC MERGE execution metrics alone are insufficient
# MAGIC for independent financial validation.
# MAGIC
# MAGIC Historical and current Delta snapshots should
# MAGIC be compared to detect unexpected changes.
# MAGIC
# MAGIC EXCEPT ALL preserves duplicate occurrences
# MAGIC and supports complete record-level comparison.
# MAGIC
# MAGIC Both DataFrames must have identical column
# MAGIC ordering because EXCEPT ALL resolves columns
# MAGIC by position rather than name.
# MAGIC
# MAGIC Delta version advancement does not necessarily
# MAGIC indicate that business records have changed.
# MAGIC
# MAGIC This test validates unchanged-batch MERGE
# MAGIC idempotency, not every possible pipeline
# MAGIC failure and recovery scenario.

# COMMAND ----------

# 10.2 Validate MERGE Idempotency Results

from pyspark.sql import functions as F
from decimal import Decimal


# ------------------------------------------------
# A. Retrieve latest Delta table version
# ------------------------------------------------

idempotency_after_version = (

    spark.sql(
        f"DESCRIBE HISTORY {SILVER_TABLE}"
    )

    .agg(F.max("version").alias("version"))

    .first()["version"]
)

assert idempotency_after_version >= (
    idempotency_before_version
)

print("PASS | Delta version validation")

print(
    "Before MERGE version:",
    idempotency_before_version
)

print(
    "After MERGE version :",
    idempotency_after_version
)


# ------------------------------------------------
# B. Read latest persistent Silver snapshot
# ------------------------------------------------

df_idempotency_after = (

    spark.read

    .format("delta")

    .option(
        "versionAsOf",
        idempotency_after_version
    )

    .table(SILVER_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

assert df_idempotency_before.schema == (
    df_idempotency_after.schema
), "Silver snapshot schema mismatch"

print("PASS | Persistent Silver snapshot readable")
print("PASS | Silver snapshot schemas match")


# ------------------------------------------------
# C. Calculate final financial metrics
# ------------------------------------------------

idempotency_after = (

    df_idempotency_after

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(
            "source_system",
            "transaction_id"
        ).alias("unique_transactions"),

        F.countDistinct("policy_id")
        .alias("unique_policies"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )

    .first()
)

assert idempotency_after["total_records"] == 10000

assert idempotency_after["unique_transactions"] == 10000

assert idempotency_after["unique_policies"] == 4000

assert idempotency_after["total_gwp"] == Decimal(
    "92497348.23"
)

print("PASS | Final Silver record count")
print("PASS | Unique financial transactions")
print("PASS | Unique policies")
print("PASS | Final Silver financial totals")


# ------------------------------------------------
# D. Calculate record and financial variance
# ------------------------------------------------

idempotency_record_variance = (

    idempotency_after["total_records"]

    - idempotency_before["total_records"]
)

idempotency_gwp_variance = (

    idempotency_after["total_gwp"]

    - idempotency_before["total_gwp"]
)

assert idempotency_record_variance == 0

assert idempotency_gwp_variance == Decimal("0.00")

print("PASS | Zero record variance")
print("PASS | Zero financial variance")


# ------------------------------------------------
# E. Validate duplicate business transaction keys
# ------------------------------------------------

idempotency_duplicate_keys = (

    df_idempotency_after

    .groupBy(*TRANSACTION_KEYS)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert idempotency_duplicate_keys == 0

print("PASS | No duplicate business keys")


# ------------------------------------------------
# F. Compare historical and current snapshots
# ------------------------------------------------

idempotency_columns = df_idempotency_before.columns

df_before_comparison = (

    df_idempotency_before

    .select(*idempotency_columns)
)

df_after_comparison = (

    df_idempotency_after

    .select(*idempotency_columns)
)

df_before_minus_after = (

    df_before_comparison

    .exceptAll(df_after_comparison)
)

df_after_minus_before = (

    df_after_comparison

    .exceptAll(df_before_comparison)
)

before_minus_after_count = (
    df_before_minus_after.count()
)

after_minus_before_count = (
    df_after_minus_before.count()
)

assert before_minus_after_count == 0, \
    "Historical records missing or changed"

assert after_minus_before_count == 0, \
    "Unexpected new or changed records"

print("PASS | Historical-to-current comparison")
print("PASS | Current-to-historical comparison")
print("PASS | All Silver record values preserved")


# ------------------------------------------------
# G. Validate persistent quarantine population
# ------------------------------------------------

idempotency_quarantine_records = (

    spark.table(QUARANTINE_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)

    .count()
)

assert idempotency_quarantine_records == 0

print("PASS | Quarantine population unchanged")


# ------------------------------------------------
# H. Validate MERGE replay execution metrics
# ------------------------------------------------

assert replay_metrics["num_affected_rows"] == 0

assert replay_metrics["num_inserted_rows"] == 0

assert replay_metrics["num_updated_rows"] == 0

assert replay_metrics["num_deleted_rows"] == 0

print("PASS | MERGE replay execution metrics")


# ------------------------------------------------
# I. Display Delta operation history
# ------------------------------------------------

df_idempotency_history = (

    spark.sql(
        f"DESCRIBE HISTORY {SILVER_TABLE}"
    )

    .select(

        "version",

        "timestamp",

        "operation",

        F.col("operationMetrics")
        .getItem("numTargetRowsInserted")
        .alias("inserted_records"),

        F.col("operationMetrics")
        .getItem("numTargetRowsUpdated")
        .alias("updated_records"),

        F.col("operationMetrics")
        .getItem("numTargetRowsDeleted")
        .alias("deleted_records")
    )

    .orderBy(F.col("version").desc())
)

display(df_idempotency_history.limit(5))


# ------------------------------------------------
# J. Display final idempotency summary
# ------------------------------------------------

print("==========================================")
print("FINAL SILVER IDEMPOTENCY VALIDATION")
print("==========================================")

print(f"Batch ID           : {BATCH_ID}")
print(f"Before version     : {idempotency_before_version}")
print(f"After version      : {idempotency_after_version}")

print("------------------------------------------")

print(
    "Original records   :",
    idempotency_before["total_records"]
)

print(
    "Final records      :",
    idempotency_after["total_records"]
)

print(
    "Unique transactions:",
    idempotency_after["unique_transactions"]
)

print(
    "Unique policies    :",
    idempotency_after["unique_policies"]
)

print(f"Record variance    : {idempotency_record_variance}")
print(f"Duplicate keys     : {idempotency_duplicate_keys}")

print("------------------------------------------")

print(
    "Original GWP       :",
    idempotency_before["total_gwp"]
)

print(
    "Final GWP          :",
    idempotency_after["total_gwp"]
)

print(f"GWP variance       : {idempotency_gwp_variance}")

print("------------------------------------------")

print(
    "Inserted records   :",
    replay_metrics["num_inserted_rows"]
)

print(
    "Updated records    :",
    replay_metrics["num_updated_rows"]
)

print(
    "Deleted records    :",
    replay_metrics["num_deleted_rows"]
)

print("------------------------------------------")

print(f"Compared columns   : {len(idempotency_columns)}")
print(f"Before minus after : {before_minus_after_count}")
print(f"After minus before : {after_minus_before_count}")
print(f"Quarantine records : {idempotency_quarantine_records}")

print("==========================================")
print("SILVER MERGE IDEMPOTENCY VALIDATION: PASS")
print("All financial records remain unchanged")
print("SILVER PROCESSING NOTEBOOK COMPLETED")
print("==========================================")