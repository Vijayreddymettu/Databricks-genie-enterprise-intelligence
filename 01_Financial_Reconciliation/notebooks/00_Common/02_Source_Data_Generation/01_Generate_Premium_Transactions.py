# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC # 01 - Generate Premium Transactions
# MAGIC
# MAGIC ## Business Purpose
# MAGIC Generate realistic insurance premium transactions
# MAGIC for financial reconciliation across multiple
# MAGIC Lakehouse processing stages.
# MAGIC
# MAGIC ## Reconciliation Scope
# MAGIC - Source to Landing
# MAGIC - Landing to Bronze
# MAGIC - Bronze to Silver
# MAGIC - Landing to Silver
# MAGIC - Silver to Gold
# MAGIC - Source to Gold
# MAGIC - Gold to General Ledger
# MAGIC
# MAGIC ## Data Classification
# MAGIC Synthetic insurance financial data.
# MAGIC
# MAGIC ## Business Grain
# MAGIC One premium transaction per source system
# MAGIC and transaction identifier.
# MAGIC
# MAGIC ## Financial Controls
# MAGIC - Signed premium amounts
# MAGIC - Accounting period consistency
# MAGIC - Transaction completeness
# MAGIC - Duplicate detection
# MAGIC - Financial variance analysis

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 1. Configuration Parameters
# MAGIC
# MAGIC ### Purpose
# MAGIC Initialize the configuration parameters required for
# MAGIC synthetic financial transaction generation.
# MAGIC
# MAGIC ### Configuration
# MAGIC - Target Unity Catalog: insurance_genie
# MAGIC - Transaction volume: 10,000 records
# MAGIC - Reporting period: January to June 2026
# MAGIC - Currency: USD
# MAGIC - Fixed random seed for reproducibility
# MAGIC - Batch identifier for processing traceability
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC Configuration parameters are initialized and available
# MAGIC for subsequent data generation steps.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC In production, configuration parameters should be
# MAGIC maintained in external configuration files, workflow
# MAGIC parameters or metadata control tables rather than
# MAGIC hardcoded within individual notebooks.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = "insurance_genie"

RECORD_COUNT = 10000
RANDOM_SEED = 42

START_DATE = "2026-01-01"
END_DATE = "2026-06-30"

BATCH_ID = "FIN_BATCH_20260630_001"
CURRENCY_CODE = "USD"

print(f"Catalog      : {CATALOG}")
print(f"Record count : {RECORD_COUNT}")
print(f"Random seed  : {RANDOM_SEED}")
print(f"Start date   : {START_DATE}")
print(f"End date     : {END_DATE}")
print(f"Batch ID     : {BATCH_ID}")
print(f"Currency     : {CURRENCY_CODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Initialize Business Reference Values
# MAGIC
# MAGIC ### Purpose
# MAGIC Define standardized insurance business attributes
# MAGIC used during synthetic transaction generation.
# MAGIC
# MAGIC ### Reference Data
# MAGIC - Source systems: Guidewire and Legacy PAS
# MAGIC - Lines of business: Five commercial insurance products
# MAGIC - Geographic coverage: Ten US states
# MAGIC - Transaction types: New business, renewal,
# MAGIC   endorsement and cancellation
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC Consistent business reference values are available
# MAGIC for generating financial transactions.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Business reference values should be maintained in
# MAGIC governed reference tables or master data management
# MAGIC systems to ensure consistency across applications
# MAGIC and reporting platforms.

# COMMAND ----------

SOURCE_SYSTEMS = [
    "GUIDEWIRE",
    "LEGACY_PAS"
]

LINES_OF_BUSINESS = [
    "Commercial Auto",
    "Commercial Property",
    "Workers Compensation",
    "General Liability",
    "Professional Liability"
]

STATES = [
    "NJ", "NY", "PA", "CT", "MA",
    "CA", "TX", "FL", "IL", "VA"
]

TRANSACTION_TYPES = [
    "NEW_BUSINESS",
    "RENEWAL",
    "ENDORSEMENT",
    "CANCELLATION"
]

print("Business reference values initialized.")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 3. Generate Base Transaction Records
# MAGIC
# MAGIC ### Purpose
# MAGIC Generate 10,000 base records using Spark's
# MAGIC distributed data processing capabilities.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Generate a unique sequential record identifier.
# MAGIC - Generate seeded random values for transaction attributes.
# MAGIC - Prepare random values for transaction types,
# MAGIC   premium amounts and transaction dates.
# MAGIC - Use separate seeds to reduce artificial correlations.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC A base Spark DataFrame containing 10,000 records
# MAGIC and supporting random attributes.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Synthetic data generation is used only for development
# MAGIC and testing. Production financial transactions would
# MAGIC be extracted from source systems using approved
# MAGIC batch, CDC, API or streaming ingestion patterns.
# MAGIC
# MAGIC The sequential record identifier will also support
# MAGIC controlled defect injection and reconciliation testing.

# COMMAND ----------

df_base = (
    spark.range(1, RECORD_COUNT + 1)
    .withColumnRenamed("id", "record_id")
    .withColumn("source_random", F.rand(RANDOM_SEED))
    .withColumn("type_random", F.rand(RANDOM_SEED + 1))
    .withColumn("amount_random", F.rand(RANDOM_SEED + 2))
    .withColumn("date_random", F.rand(RANDOM_SEED + 3))
    .withColumn("lob_random", F.rand(RANDOM_SEED + 4))
    .withColumn("state_random", F.rand(RANDOM_SEED + 5))
)

display(df_base.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 4. Generate Business Identifiers and Attributes
# MAGIC
# MAGIC ### Purpose
# MAGIC Transform base records into insurance premium
# MAGIC transactions with meaningful business attributes.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Generate unique transaction identifiers.
# MAGIC - Generate 4,000 distinct policy identifiers.
# MAGIC - Associate each policy with a consistent source system.
# MAGIC - Assign insurance transaction types.
# MAGIC - Assign consistent lines of business and states
# MAGIC   to each policy.
# MAGIC
# MAGIC ### Business Grain
# MAGIC One financial transaction per source system
# MAGIC and transaction identifier.
# MAGIC
# MAGIC ### Business Key
# MAGIC source_system + transaction_id
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC 10,000 financial transaction records associated
# MAGIC with 4,000 unique insurance policies.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC A policy can contain multiple financial transactions.
# MAGIC Policy ID alone must not be used as the unique
# MAGIC transaction key during reconciliation.
# MAGIC
# MAGIC Consistent policy attributes are essential for
# MAGIC accurate dimensional modeling and financial reporting.

# COMMAND ----------

df_transactions = (
    df_base

    .withColumn(
        "transaction_id",
        F.concat(
            F.lit("TXN-"),
            F.lpad(F.col("record_id").cast("string"), 8, "0")
        )
    )

    .withColumn(
        "policy_id",
        F.concat(
            F.lit("POL-"),
            F.lpad(
                ((F.col("record_id") - 1) % 4000 + 1)
                .cast("string"),
                6,
                "0"
            )
        )
    )

    .withColumn(
        "source_system",
        F.when(
            (F.col("record_id") - 1) % 4000 < 2800,
            "GUIDEWIRE"
        ).otherwise("LEGACY_PAS")
    )

    .withColumn(
        "transaction_type",
        F.when(F.col("type_random") < 0.35, "NEW_BUSINESS")
         .when(F.col("type_random") < 0.75, "RENEWAL")
         .when(F.col("type_random") < 0.90, "ENDORSEMENT")
         .otherwise("CANCELLATION")
    )

    .withColumn(
        "line_of_business",
        F.element_at(
            F.array(*[F.lit(x) for x in LINES_OF_BUSINESS]),
            (
                (F.col("record_id") - 1) % 4000
                % len(LINES_OF_BUSINESS) + 1
            ).cast("int")
        )
    )

    .withColumn(
        "state",
        F.element_at(
            F.array(*[F.lit(x) for x in STATES]),
            (
                (F.col("record_id") - 1) % 4000
                % len(STATES) + 1
            ).cast("int")
        )
    )
)

display(
    df_transactions.select(
        "transaction_id",
        "policy_id",
        "source_system",
        "transaction_type",
        "line_of_business",
        "state"
    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 5. Generate Financial Dates and Premium Amounts
# MAGIC
# MAGIC ### Purpose
# MAGIC Generate financial transaction dates, accounting
# MAGIC periods and signed premium amounts required for
# MAGIC Gross Written Premium (GWP) reconciliation.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Generate transaction dates between January
# MAGIC   and June 2026.
# MAGIC - Initialize accounting dates from transaction dates.
# MAGIC - Derive monthly accounting periods.
# MAGIC - Generate base premium amounts.
# MAGIC - Apply transaction-specific premium sign rules.
# MAGIC - Assign currency, batch ID and ingestion timestamp.
# MAGIC
# MAGIC ### Financial Business Rules
# MAGIC | Transaction Type | Premium Treatment |
# MAGIC |---|---|
# MAGIC | New Business | Positive |
# MAGIC | Renewal | Positive |
# MAGIC | Endorsement | Positive or negative |
# MAGIC | Cancellation | Negative |
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC Financial transactions containing valid dates,
# MAGIC accounting periods and signed premium amounts.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Financial amounts should use fixed-precision
# MAGIC decimal data types rather than floating-point types.
# MAGIC
# MAGIC Accounting dates and transaction dates may differ
# MAGIC in production because of posting delays, adjustments
# MAGIC and accounting-period closure.
# MAGIC
# MAGIC Premium sign rules must be approved by Finance.
# MAGIC The fixed ingestion timestamp is used only for
# MAGIC reproducible synthetic testing.

# COMMAND ----------

df_financial = (
    df_transactions

    .withColumn(
        "transaction_date",
        F.date_add(
            F.to_date(F.lit(START_DATE)),
            F.floor(
                F.col("date_random") *
                (
                    F.datediff(
                        F.to_date(F.lit(END_DATE)),
                        F.to_date(F.lit(START_DATE))
                    ) + 1
                )
            ).cast("int")
        )
    )

    .withColumn(
        "accounting_date",
        F.col("transaction_date")
    )

    .withColumn(
        "accounting_period",
        F.date_format("accounting_date", "yyyy-MM")
    )

    .withColumn(
        "base_premium",
        F.round(
            F.lit(1000) +
            F.col("amount_random") * 24000,
            2
        )
    )

    .withColumn(
        "premium_amount",
        F.when(
            F.col("transaction_type") == "CANCELLATION",
            -F.col("base_premium") * 0.40
        )
        .when(
            F.col("transaction_type") == "ENDORSEMENT",
            F.when(
                F.col("record_id") % 2 == 0,
                F.col("base_premium") * 0.15
            ).otherwise(
                -F.col("base_premium") * 0.15
            )
        )
        .otherwise(F.col("base_premium"))
        .cast("decimal(18,2)")
    )

    .withColumn(
        "currency_code",
        F.lit(CURRENCY_CODE)
    )

    .withColumn(
        "batch_id",
        F.lit(BATCH_ID)
    )

    .withColumn(
        "ingestion_timestamp",
        F.lit("2026-07-01 06:00:00").cast("timestamp")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 6. Prepare the Final Source Data Model
# MAGIC
# MAGIC ### Purpose
# MAGIC Create the standardized source financial transaction
# MAGIC DataFrame by selecting the required business,
# MAGIC financial and audit attributes.
# MAGIC
# MAGIC ### Data Categories
# MAGIC - Business identifiers
# MAGIC - Source system attributes
# MAGIC - Insurance policy attributes
# MAGIC - Financial transaction attributes
# MAGIC - Accounting dates and periods
# MAGIC - Signed premium amounts
# MAGIC - Currency information
# MAGIC - Batch and ingestion metadata
# MAGIC
# MAGIC ### Processing Logic
# MAGIC Remove intermediate random generation attributes
# MAGIC and retain only the required source data columns.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC A structured source DataFrame ready for baseline
# MAGIC validation and subsequent persistence.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Source-aligned datasets should preserve business
# MAGIC keys, original financial values and ingestion
# MAGIC metadata to support auditability, replay and
# MAGIC end-to-end reconciliation.
# MAGIC
# MAGIC The source baseline must remain unchanged when
# MAGIC controlled defects are introduced into downstream
# MAGIC processing stages.

# COMMAND ----------

df_source = df_financial.select(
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
    "ingestion_timestamp"
)

display(df_source.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Validate the Source Financial Baseline
# MAGIC
# MAGIC ### Purpose
# MAGIC Establish independent financial and record-level
# MAGIC control totals before processing transactions
# MAGIC through the Lakehouse.
# MAGIC
# MAGIC ### Validation Controls
# MAGIC | Control | Expected Result |
# MAGIC |---|---|
# MAGIC | Total records | 10,000 |
# MAGIC | Unique transactions | 10,000 |
# MAGIC | Unique policies | 4,000 |
# MAGIC | Total GWP | Calculated during execution |
# MAGIC | Minimum transaction date | Within reporting period |
# MAGIC | Maximum transaction date | Within reporting period |
# MAGIC
# MAGIC ### Reconciliation Measures
# MAGIC - Record count
# MAGIC - Distinct business key count
# MAGIC - Distinct policy count
# MAGIC - Total signed premium amount
# MAGIC - Minimum and maximum transaction dates
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC A verified financial baseline that can be used
# MAGIC to validate downstream processing results.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Financial control totals should be captured
# MAGIC independently of downstream transformations.
# MAGIC
# MAGIC These controls provide the foundation for:
# MAGIC - Source-to-Landing reconciliation
# MAGIC - Landing-to-Bronze reconciliation
# MAGIC - Bronze-to-Silver reconciliation
# MAGIC - Landing-to-Silver reconciliation
# MAGIC - Silver-to-Gold reconciliation
# MAGIC - Source-to-Gold reconciliation
# MAGIC - Gold-to-General-Ledger reconciliation
# MAGIC
# MAGIC Comparisons must use consistent accounting periods,
# MAGIC currency, business grain and financial definitions.

# COMMAND ----------

df_baseline = df_source.agg(
    F.count("*").alias("total_records"),

    F.countDistinct(
        "source_system",
        "transaction_id"
    ).alias("unique_transactions"),

    F.countDistinct("policy_id").alias("unique_policies"),

    F.sum("premium_amount").alias("total_gwp"),

    F.min("transaction_date").alias("min_transaction_date"),

    F.max("transaction_date").alias("max_transaction_date")
)

display(df_baseline)

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 8. Validate Financial Totals by Transaction Type
# MAGIC
# MAGIC ### Purpose
# MAGIC Validate the distribution and financial behavior
# MAGIC of each insurance transaction type.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC Group financial transactions by transaction type
# MAGIC and calculate:
# MAGIC
# MAGIC - Transaction count
# MAGIC - Total signed premium amount
# MAGIC - Minimum premium amount
# MAGIC - Maximum premium amount
# MAGIC
# MAGIC ### Expected Financial Behavior
# MAGIC | Transaction Type | Minimum | Maximum |
# MAGIC |---|---|---|
# MAGIC | Cancellation | Negative | Negative |
# MAGIC | Endorsement | Negative | Positive |
# MAGIC | New Business | Positive | Positive |
# MAGIC | Renewal | Positive | Positive |
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC Financial transaction totals follow the defined
# MAGIC business rules without unexpected premium signs.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC A matching overall financial total does not
# MAGIC necessarily guarantee transaction-level accuracy.
# MAGIC
# MAGIC Positive and negative discrepancies can offset
# MAGIC each other and hide underlying financial issues.
# MAGIC
# MAGIC Reconciliation should therefore be performed
# MAGIC at multiple levels:
# MAGIC - Overall financial total
# MAGIC - Source system
# MAGIC - Accounting period
# MAGIC - Line of business
# MAGIC - Transaction type
# MAGIC - Policy
# MAGIC - Individual financial transaction
# MAGIC
# MAGIC These validation results will also be used as
# MAGIC independent benchmarks when evaluating
# MAGIC Databricks Genie-generated financial answers.

# COMMAND ----------

display(
    df_source
    .groupBy("transaction_type")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("premium_amount").alias("total_premium"),
        F.min("premium_amount").alias("minimum_premium"),
        F.max("premium_amount").alias("maximum_premium")
    )
    .orderBy("transaction_type")
)

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 9. Persist Original Source Financial Transactions
# MAGIC
# MAGIC ### Purpose
# MAGIC Persist the validated source financial transactions
# MAGIC as a managed Delta table in Unity Catalog.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Validate the original financial baseline.
# MAGIC - Persist the source DataFrame as a Delta table.
# MAGIC - Preserve transaction identifiers, policy identifiers,
# MAGIC   source systems, financial amounts and accounting periods.
# MAGIC - Retain batch and ingestion metadata.
# MAGIC
# MAGIC ### Target Table
# MAGIC insurance_genie.audit.source_premium_snapshot
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Total records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC
# MAGIC ### Production Consideration
# MAGIC The original source snapshot serves as an independent
# MAGIC reference for downstream financial reconciliation.
# MAGIC
# MAGIC Source snapshots should be protected against
# MAGIC unauthorized modifications and retained by batch.
# MAGIC
# MAGIC Subsequent notebooks will read this persistent
# MAGIC Delta table rather than regenerate source data.

# COMMAND ----------

# 9. Persist Original Source Financial Transactions

from decimal import Decimal

SOURCE_TABLE = (
    "insurance_genie.audit.source_premium_snapshot"
)

# Validate the source before persistence
source_validation = df_source.agg(
    F.count("*").alias("total_records"),
    F.sum("premium_amount").alias("total_gwp")
).first()

assert source_validation["total_records"] == 10000, \
    "Source record count mismatch"

assert source_validation["total_gwp"] == Decimal("92497348.23"), \
    "Source financial total mismatch"

# Persist the validated source transactions
(
    df_source.write
    .format("delta")
    .mode("error")
    .saveAsTable(SOURCE_TABLE)
)

print("Source snapshot successfully persisted")
print(f"Target table: {SOURCE_TABLE}")

display(spark.table(SOURCE_TABLE).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 10. Persist Source Financial Control Totals
# MAGIC
# MAGIC ### Purpose
# MAGIC Establish persistent source financial control totals
# MAGIC for downstream financial reconciliation.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC Read the persisted source financial snapshot
# MAGIC and calculate the following controls:
# MAGIC
# MAGIC - Total record count
# MAGIC - Unique transaction count
# MAGIC - Unique policy count
# MAGIC - Total Gross Written Premium (GWP)
# MAGIC - Minimum transaction date
# MAGIC - Maximum transaction date
# MAGIC - Batch identifier
# MAGIC - Currency code
# MAGIC - Control execution timestamp
# MAGIC
# MAGIC ### Source Table
# MAGIC insurance_genie.audit.source_premium_snapshot
# MAGIC
# MAGIC ### Target Table
# MAGIC insurance_genie.audit.source_financial_control
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Total records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Accounting period: January to June 2026
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Source financial controls must be established
# MAGIC before downstream data transformations.
# MAGIC
# MAGIC Financial control totals should be maintained
# MAGIC by batch and currency to support historical
# MAGIC reconciliation, auditability and investigation.
# MAGIC
# MAGIC Expected source controls must not be recalculated
# MAGIC from downstream transformed data.
# MAGIC
# MAGIC These controls will also serve as independent
# MAGIC benchmarks for evaluating financial answers
# MAGIC generated by Databricks Genie.

# COMMAND ----------

# 10. Persist Source Financial Control Totals

CONTROL_TABLE = (
    "insurance_genie.audit.source_financial_control"
)

df_source_control = (
    spark.table(SOURCE_TABLE)

    .groupBy(
        "batch_id",
        "currency_code"
    )

    .agg(
        F.count("*").alias("total_records"),

        F.countDistinct(
            "source_system",
            "transaction_id"
        ).alias("unique_transactions"),

        F.countDistinct(
            "policy_id"
        ).alias("unique_policies"),

        F.sum(
            "premium_amount"
        ).alias("total_gwp"),

        F.min(
            "transaction_date"
        ).alias("min_transaction_date"),

        F.max(
            "transaction_date"
        ).alias("max_transaction_date")
    )

    .withColumn(
        "data_stage",
        F.lit("SOURCE")
    )

    .withColumn(
        "control_timestamp",
        F.current_timestamp()
    )
)

# Persist financial control totals
(
    df_source_control.write
    .format("delta")
    .mode("error")
    .saveAsTable(CONTROL_TABLE)
)

print("Source financial controls successfully persisted")
print(f"Target table: {CONTROL_TABLE}")

display(spark.table(CONTROL_TABLE))

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 11. Final Source Persistence Validation
# MAGIC
# MAGIC ### Purpose
# MAGIC Verify that both persisted source tables match
# MAGIC the original validated financial baseline.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Read the persisted source transaction table.
# MAGIC - Independently calculate financial control totals.
# MAGIC - Read the persisted financial control table.
# MAGIC - Compare both tables against the original baseline.
# MAGIC - Validate record counts, distinct transaction counts,
# MAGIC   distinct policy counts, GWP and transaction dates.
# MAGIC - Stop processing if any validation fails.
# MAGIC
# MAGIC ### Source Tables
# MAGIC insurance_genie.audit.source_premium_snapshot
# MAGIC
# MAGIC insurance_genie.audit.source_financial_control
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Total records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Minimum transaction date: 2026-01-01
# MAGIC - Maximum transaction date: 2026-06-30
# MAGIC - Validation status: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Every processing notebook must validate its
# MAGIC persistent output before downstream execution.
# MAGIC
# MAGIC This enables independent notebook execution,
# MAGIC failure isolation, restart, recovery and auditability.
# MAGIC
# MAGIC The validated source tables will serve as the
# MAGIC independent financial reference for Landing,
# MAGIC Bronze, Silver, Gold and Genie investigations.
# MAGIC
# MAGIC Subsequent notebooks will consume persistent
# MAGIC tables without rerunning source generation.

# COMMAND ----------

# 11. Final Source Persistence Validation

from decimal import Decimal
from datetime import date

# Define the original verified financial baseline
expected = {
    "total_records": 10000,
    "unique_transactions": 10000,
    "unique_policies": 4000,
    "total_gwp": Decimal("92497348.23"),
    "min_transaction_date": date(2026, 1, 1),
    "max_transaction_date": date(2026, 6, 30)
}

# Independently calculate persisted source totals
source_result = (
    spark.table(SOURCE_TABLE)
    .agg(
        F.count("*").alias("total_records"),

        F.countDistinct(
            "source_system",
            "transaction_id"
        ).alias("unique_transactions"),

        F.countDistinct(
            "policy_id"
        ).alias("unique_policies"),

        F.sum(
            "premium_amount"
        ).alias("total_gwp"),

        F.min(
            "transaction_date"
        ).alias("min_transaction_date"),

        F.max(
            "transaction_date"
        ).alias("max_transaction_date")
    )
    .first()
)

# Read persisted financial control totals
control_df = spark.table(CONTROL_TABLE)

assert control_df.count() == 1, \
    "Unexpected number of financial control records"

control_result = control_df.first()

# Validate both tables against the original baseline
for metric, expected_value in expected.items():

    assert source_result[metric] == expected_value, \
        f"Source snapshot mismatch: {metric}"

    assert control_result[metric] == expected_value, \
        f"Financial control mismatch: {metric}"

    print(f"PASS | {metric}: {expected_value}")

# Validate batch metadata
assert control_result["batch_id"] == BATCH_ID, \
    "Batch ID mismatch"

assert control_result["currency_code"] == "USD", \
    "Currency mismatch"

assert control_result["data_stage"] == "SOURCE", \
    "Data stage mismatch"

print("==========================================")
print("FINAL SOURCE PERSISTENCE VALIDATION: PASS")
print("Both persisted tables match the baseline")
print("Source data generation notebook completed")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC