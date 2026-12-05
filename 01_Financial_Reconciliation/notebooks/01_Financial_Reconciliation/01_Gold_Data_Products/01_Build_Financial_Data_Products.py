# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC # Gold Financial Data Products
# MAGIC
# MAGIC ## Use Case 1 - Financial Reconciliation
# MAGIC
# MAGIC ### Objective
# MAGIC
# MAGIC Build governed, business-ready financial data
# MAGIC products from validated Silver premium
# MAGIC transactions to support financial reporting,
# MAGIC financial reconciliation and Databricks Genie.
# MAGIC
# MAGIC ### Input Tables
# MAGIC
# MAGIC - insurance_genie.silver.premium_transactions
# MAGIC - insurance_genie.audit.source_financial_control
# MAGIC
# MAGIC ### Output Tables
# MAGIC
# MAGIC - insurance_genie.gold.fact_premium_transactions
# MAGIC - insurance_genie.gold.agg_monthly_gwp
# MAGIC
# MAGIC ### Business Capabilities
# MAGIC
# MAGIC - Transaction-level financial investigation
# MAGIC - Monthly Gross Written Premium reporting
# MAGIC - Source-system financial reconciliation
# MAGIC - Line-of-business premium analysis
# MAGIC - Accounting-period financial analysis
# MAGIC - Transaction-type premium analysis
# MAGIC - State-level premium analysis
# MAGIC - Databricks Genie financial investigations
# MAGIC
# MAGIC ### Financial Business Rules
# MAGIC
# MAGIC - Preserve original financial transaction keys.
# MAGIC - Preserve signed premium amounts.
# MAGIC - Maintain decimal precision.
# MAGIC - Retain accounting dates and accounting periods.
# MAGIC - Do not mix currencies in financial aggregations.
# MAGIC - Do not silently remove financial transactions.
# MAGIC - Reconcile Gold financial totals against Silver
# MAGIC   and independent source financial controls.
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC Gold financial data products must be governed,
# MAGIC reproducible, auditable and independently
# MAGIC reconcilable.
# MAGIC
# MAGIC Transaction-level and aggregated financial
# MAGIC data products serve different business needs.
# MAGIC
# MAGIC Gold aggregation must not introduce unexplained
# MAGIC financial variances.
# MAGIC
# MAGIC Databricks Genie provides conversational
# MAGIC financial analysis but does not replace
# MAGIC deterministic financial reconciliation controls.
# MAGIC
# MAGIC This notebook uses synthetic insurance data
# MAGIC within Databricks Free Edition.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Initialize Gold Processing Configuration
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Initialize the configuration required to build
# MAGIC Gold financial data products.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC - Define the persistent Silver input table.
# MAGIC - Define the independent financial control table.
# MAGIC - Define the Gold transaction-level fact table.
# MAGIC - Define the Gold monthly GWP aggregation table.
# MAGIC - Define the financial batch and currency.
# MAGIC - Define the business transaction keys.
# MAGIC - Define the monthly aggregation dimensions.
# MAGIC - Retrieve expected financial control totals.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC - Gold processing configuration initialized.
# MAGIC - Independent financial control available.
# MAGIC - Expected financial record count: 10,000.
# MAGIC - Expected unique transactions: 10,000.
# MAGIC - Expected unique policies: 4,000.
# MAGIC - Expected GWP: 92,497,348.23 USD.
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC Financial control totals must originate from
# MAGIC an independent source financial control.
# MAGIC
# MAGIC Do not calculate expected financial totals
# MAGIC from the same target dataset being validated.
# MAGIC
# MAGIC Use fully qualified Unity Catalog table names.
# MAGIC
# MAGIC Keep configuration separate from transformation
# MAGIC and persistence logic.
# MAGIC
# MAGIC In production, batch identifiers should be
# MAGIC supplied through workflow parameters.

# COMMAND ----------

# 1. Initialize Gold Processing Configuration

from pyspark.sql import functions as F
from pyspark.sql import types as T
from decimal import Decimal


# ------------------------------------------------
# A. Define catalog and persistent table names
# ------------------------------------------------

CATALOG = "insurance_genie"

SILVER_TABLE = (
    "insurance_genie.silver.premium_transactions"
)

CONTROL_TABLE = (
    "insurance_genie.audit.source_financial_control"
)

SOURCE_TABLE = (
    "insurance_genie.audit.source_premium_snapshot"
)

GOLD_FACT_TABLE = (
    "insurance_genie.gold.fact_premium_transactions"
)

GOLD_AGG_TABLE = (
    "insurance_genie.gold.agg_monthly_gwp"
)


# ------------------------------------------------
# B. Define financial processing parameters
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

PREMIUM_DATA_TYPE = "decimal(18,2)"


# ------------------------------------------------
# C. Define monthly aggregation dimensions
# ------------------------------------------------

AGGREGATION_COLUMNS = [
    "batch_id",
    "accounting_period",
    "source_system",
    "line_of_business",
    "state",
    "transaction_type",
    "currency_code"
]


# ------------------------------------------------
# D. Validate required persistent input tables
# ------------------------------------------------

for table_name in [
    SILVER_TABLE,
    CONTROL_TABLE,
    SOURCE_TABLE
]:

    assert spark.catalog.tableExists(table_name), \
        f"Required table unavailable: {table_name}"

    print(f"PASS | Table available: {table_name}")


# ------------------------------------------------
# E. Read independent financial control
# ------------------------------------------------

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
# F. Retrieve expected financial metrics
# ------------------------------------------------

EXPECTED_RECORDS = int(
    control_record["total_records"]
)

EXPECTED_TRANSACTIONS = int(
    control_record["unique_transactions"]
)

EXPECTED_POLICIES = int(
    control_record["unique_policies"]
)

EXPECTED_GWP = Decimal(
    str(control_record["total_gwp"])
)


# ------------------------------------------------
# G. Validate known financial baseline
# ------------------------------------------------

assert EXPECTED_RECORDS == 10000

assert EXPECTED_TRANSACTIONS == 10000

assert EXPECTED_POLICIES == 4000

assert EXPECTED_GWP == Decimal("92497348.23")

print("PASS | Independent financial baseline")


# ------------------------------------------------
# H. Display Gold configuration
# ------------------------------------------------

print("==========================================")
print("GOLD PROCESSING CONFIGURATION")
print("==========================================")

print(f"Catalog             : {CATALOG}")
print(f"Silver table        : {SILVER_TABLE}")
print(f"Source table        : {SOURCE_TABLE}")
print(f"Control table       : {CONTROL_TABLE}")

print("------------------------------------------")

print(f"Gold fact table     : {GOLD_FACT_TABLE}")
print(f"Gold aggregate table: {GOLD_AGG_TABLE}")

print("------------------------------------------")

print(f"Batch ID            : {BATCH_ID}")
print(f"Currency            : {CURRENCY_CODE}")
print(f"Source systems      : {SOURCE_SYSTEMS}")
print(f"Transaction types   : {TRANSACTION_TYPES}")
print(f"Transaction keys    : {TRANSACTION_KEYS}")

print("------------------------------------------")

print("Aggregation dimensions:")

for column in AGGREGATION_COLUMNS:
    print(f"  - {column}")

print("------------------------------------------")

print(f"Expected records     : {EXPECTED_RECORDS}")
print(f"Expected transactions: {EXPECTED_TRANSACTIONS}")
print(f"Expected policies    : {EXPECTED_POLICIES}")
print(f"Expected GWP         : {EXPECTED_GWP}")
print(f"Premium data type    : {PREMIUM_DATA_TYPE}")

print("==========================================")
print("GOLD CONFIGURATION INITIALIZED")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 2. Read and Validate Persistent Silver Input
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Read the persistent Silver financial transactions
# MAGIC and independently validate their readiness for
# MAGIC Gold financial processing.
# MAGIC
# MAGIC ### Input Tables
# MAGIC
# MAGIC - insurance_genie.silver.premium_transactions
# MAGIC - insurance_genie.audit.source_financial_control
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC - Read the selected financial batch from Silver.
# MAGIC - Validate required financial and metadata columns.
# MAGIC - Validate premium and financial date data types.
# MAGIC - Validate business transaction key uniqueness.
# MAGIC - Validate source systems and transaction types.
# MAGIC - Validate financial currency and DQ status.
# MAGIC - Validate accounting period consistency.
# MAGIC - Validate premium sign business rules.
# MAGIC - Compare financial totals against independent
# MAGIC   source financial controls.
# MAGIC - Generate source-system financial summaries.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC - Silver records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Distinct source files: 12
# MAGIC - Invalid business keys: 0
# MAGIC - Duplicate business keys: 0
# MAGIC - Invalid financial records: 0
# MAGIC - Invalid accounting periods: 0
# MAGIC - Invalid DQ status records: 0
# MAGIC - Financial variance: 0.00 USD
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC Gold processing must not blindly assume that
# MAGIC upstream Silver processing completed correctly.
# MAGIC
# MAGIC Persistent input data should be independently
# MAGIC validated before financial data products
# MAGIC are generated.
# MAGIC
# MAGIC Financial discrepancies must not be silently
# MAGIC corrected or ignored.
# MAGIC
# MAGIC Failed validation should prevent publication
# MAGIC of certified Gold financial data products.
# MAGIC
# MAGIC This notebook validates the clean financial
# MAGIC baseline before controlled discrepancy
# MAGIC scenarios are introduced.

# COMMAND ----------

# 2. Read and Validate Persistent Silver Input

# ------------------------------------------------
# A. Read persistent Silver financial transactions
# ------------------------------------------------

df_silver = (

    spark.table(SILVER_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

print("PASS | Persistent Silver table readable")


# ------------------------------------------------
# B. Validate required Silver columns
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
    "source_file_path",
    "source_file_name",
    "bronze_ingestion_timestamp",
    "dq_status"
]

missing_columns = [

    column

    for column in required_columns

    if column not in df_silver.columns
]

assert not missing_columns, \
    f"Missing Silver columns: {missing_columns}"

print("PASS | Required Silver columns")

print(
    "Total Silver columns:",
    len(df_silver.columns)
)


# ------------------------------------------------
# C. Validate financial data types
# ------------------------------------------------

silver_schema = {

    field.name: field.dataType.simpleString()

    for field in df_silver.schema.fields
}

assert silver_schema["premium_amount"] == (
    PREMIUM_DATA_TYPE
), "Invalid premium data type"

assert silver_schema["transaction_date"] == "date"

assert silver_schema["accounting_date"] == "date"

print("PASS | Premium data type: decimal(18,2)")
print("PASS | Transaction date data type")
print("PASS | Accounting date data type")


# ------------------------------------------------
# D. Validate financial transaction business keys
# ------------------------------------------------

invalid_keys = (

    df_silver

    .filter(

        F.col("source_system").isNull() |

        F.col("transaction_id").isNull() |

        F.col("policy_id").isNull() |

        (F.trim(F.col("source_system")) == "") |

        (F.trim(F.col("transaction_id")) == "") |

        (F.trim(F.col("policy_id")) == "")
    )

    .count()
)

assert invalid_keys == 0, \
    "Invalid financial transaction keys"

duplicate_keys = (

    df_silver

    .groupBy(*TRANSACTION_KEYS)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert duplicate_keys == 0, \
    "Duplicate Silver business keys"

print("PASS | Valid business transaction keys")
print("PASS | No duplicate business keys")


# ------------------------------------------------
# E. Validate source systems and transaction types
# ------------------------------------------------

invalid_source_records = (

    df_silver

    .filter(

        F.col("source_system").isNull() |

        ~F.col("source_system").isin(SOURCE_SYSTEMS)
    )

    .count()
)

invalid_transaction_types = (

    df_silver

    .filter(

        F.col("transaction_type").isNull() |

        ~F.col("transaction_type").isin(
            TRANSACTION_TYPES
        )
    )

    .count()
)

assert invalid_source_records == 0

assert invalid_transaction_types == 0

print("PASS | Supported source systems")
print("PASS | Supported transaction types")


# ------------------------------------------------
# F. Validate currency and data quality status
# ------------------------------------------------

invalid_currency_records = (

    df_silver

    .filter(

        F.col("currency_code").isNull() |

        (F.col("currency_code") != CURRENCY_CODE)
    )

    .count()
)

invalid_dq_records = (

    df_silver

    .filter(

        F.col("dq_status").isNull() |

        (F.col("dq_status") != "PASS")
    )

    .count()
)

assert invalid_currency_records == 0

assert invalid_dq_records == 0

print("PASS | Financial currency")
print("PASS | Silver data quality status")


# ------------------------------------------------
# G. Validate accounting period consistency
# ------------------------------------------------

invalid_accounting_periods = (

    df_silver

    .filter(

        F.col("accounting_date").isNull() |

        F.col("accounting_period").isNull() |

        (
            F.col("accounting_period") !=

            F.date_format(
                F.col("accounting_date"),
                "yyyy-MM"
            )
        )
    )

    .count()
)

assert invalid_accounting_periods == 0, \
    "Invalid accounting period records"

print("PASS | Accounting period consistency")


# ------------------------------------------------
# H. Validate financial premium sign rules
# ------------------------------------------------

invalid_financial_records = (

    df_silver

    .filter(

        F.col("premium_amount").isNull() |

        (
            F.col("transaction_type").isin(
                "NEW_BUSINESS",
                "RENEWAL"
            )

            & (F.col("premium_amount") <= 0)
        ) |

        (
            (F.col("transaction_type") == "CANCELLATION")

            & (F.col("premium_amount") >= 0)
        ) |

        (
            (F.col("transaction_type") == "ENDORSEMENT")

            & (F.col("premium_amount") == 0)
        )
    )

    .count()
)

assert invalid_financial_records == 0, \
    "Invalid financial premium records"

print("PASS | Financial premium sign rules")


# ------------------------------------------------
# I. Validate source file traceability
# ------------------------------------------------

invalid_metadata_records = (

    df_silver

    .filter(

        F.col("source_file_path").isNull() |

        F.col("source_file_name").isNull() |

        F.col("bronze_ingestion_timestamp").isNull() |

        (F.trim(F.col("source_file_path")) == "") |

        (F.trim(F.col("source_file_name")) == "")
    )

    .count()
)

assert invalid_metadata_records == 0

print("PASS | Source file and ingestion metadata")


# ------------------------------------------------
# J. Calculate Silver financial metrics
# ------------------------------------------------

silver_metrics = (

    df_silver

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
        .alias("total_gwp"),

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
# K. Reconcile against independent financial controls
# ------------------------------------------------

assert silver_metrics["total_records"] == (
    EXPECTED_RECORDS
)

assert silver_metrics["unique_transactions"] == (
    EXPECTED_TRANSACTIONS
)

assert silver_metrics["unique_policies"] == (
    EXPECTED_POLICIES
)

assert silver_metrics["total_gwp"] == (
    EXPECTED_GWP
)

# Lab-specific file inventory validation

assert silver_metrics["distinct_source_files"] == 12

silver_gwp_variance = (

    silver_metrics["total_gwp"]

    - EXPECTED_GWP
)

assert silver_gwp_variance == Decimal("0.00")

print("PASS | Independent record count")
print("PASS | Independent transaction count")
print("PASS | Independent policy count")
print("PASS | Independent financial totals")
print("PASS | Source file inventory")
print("PASS | Zero financial variance")


# ------------------------------------------------
# L. Generate source-system financial summary
# ------------------------------------------------

df_silver_source_summary = (

    df_silver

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
# M. Display final Silver input validation summary
# ------------------------------------------------

print("==========================================")
print("GOLD INPUT VALIDATION SUMMARY")
print("==========================================")

print(f"Batch ID            : {BATCH_ID}")

print(f"Silver table        : {SILVER_TABLE}")

print("------------------------------------------")

print(
    "Total records       :",
    silver_metrics["total_records"]
)

print(
    "Unique transactions :",
    silver_metrics["unique_transactions"]
)

print(
    "Unique policies     :",
    silver_metrics["unique_policies"]
)

print(
    "Distinct source files:",
    silver_metrics["distinct_source_files"]
)

print("------------------------------------------")

print(f"Expected GWP        : {EXPECTED_GWP}")

print(
    "Actual Silver GWP   :",
    silver_metrics["total_gwp"]
)

print(f"GWP variance        : {silver_gwp_variance}")

print("------------------------------------------")

print(f"Invalid business keys : {invalid_keys}")
print(f"Duplicate keys        : {duplicate_keys}")
print(f"Invalid source records: {invalid_source_records}")
print(f"Invalid txn types     : {invalid_transaction_types}")
print(f"Invalid currency      : {invalid_currency_records}")
print(f"Invalid DQ status     : {invalid_dq_records}")
print(f"Invalid periods       : {invalid_accounting_periods}")
print(f"Invalid financials    : {invalid_financial_records}")
print(f"Invalid metadata      : {invalid_metadata_records}")

print("==========================================")
print("GOLD INPUT VALIDATION: PASS")
print("Silver data is ready for Gold processing")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 3. Build Transaction-Level Financial Fact
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Transform validated Silver premium transactions
# MAGIC into a business-oriented Gold financial fact
# MAGIC supporting financial reporting, reconciliation
# MAGIC and Databricks Genie investigations.
# MAGIC
# MAGIC ### Input
# MAGIC
# MAGIC insurance_genie.silver.premium_transactions
# MAGIC
# MAGIC ### Target
# MAGIC
# MAGIC insurance_genie.gold.fact_premium_transactions
# MAGIC
# MAGIC ### Fact Table Grain
# MAGIC
# MAGIC One row per unique combination of:
# MAGIC
# MAGIC - source_system
# MAGIC - transaction_id
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC - Select business-relevant financial attributes.
# MAGIC - Preserve original business transaction keys.
# MAGIC - Preserve signed premium amounts.
# MAGIC - Derive transaction-specific premium measures.
# MAGIC - Derive an additive transaction count measure.
# MAGIC - Preserve accounting dates and periods.
# MAGIC - Preserve source file and ingestion traceability.
# MAGIC - Validate financial measure consistency.
# MAGIC - Validate transaction uniqueness.
# MAGIC - Reconcile transaction-level financial totals
# MAGIC   against validated Silver data and independent
# MAGIC   source financial controls.
# MAGIC
# MAGIC ### Financial Measures
# MAGIC
# MAGIC - premium_amount
# MAGIC - new_business_premium
# MAGIC - renewal_premium
# MAGIC - endorsement_premium
# MAGIC - cancellation_premium
# MAGIC - transaction_count
# MAGIC
# MAGIC ### Business Rules
# MAGIC
# MAGIC - New business premium is positive.
# MAGIC - Renewal premium is positive.
# MAGIC - Endorsement premium can be positive or negative.
# MAGIC - Cancellation premium is negative.
# MAGIC - Non-applicable premium measures contain zero.
# MAGIC - The sum of transaction-specific premium measures
# MAGIC   must equal the original signed premium amount.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC - Financial fact records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Duplicate business keys: 0
# MAGIC - Financial measure mismatches: 0
# MAGIC - Financial payload mismatches: 0
# MAGIC - Financial variance: 0.00 USD
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC Financial fact tables must preserve the original
# MAGIC transaction grain to support auditability and
# MAGIC transaction-level financial investigations.
# MAGIC
# MAGIC Financial amounts must use decimal data types
# MAGIC rather than floating-point data types.
# MAGIC
# MAGIC Cancellation and endorsement signs must not be
# MAGIC changed simply to simplify reporting.
# MAGIC
# MAGIC Derived financial measures must not introduce
# MAGIC double counting.
# MAGIC
# MAGIC The original premium amount remains the canonical
# MAGIC signed GWP measure for this project.
# MAGIC
# MAGIC This section prepares and validates the Gold
# MAGIC DataFrame. Persistent Delta table creation will
# MAGIC occur in the designated Gold persistence section.

# COMMAND ----------

# 3. Build Transaction-Level Financial Fact

# ------------------------------------------------
# A. Define Gold transaction fact columns
# ------------------------------------------------

fact_columns = [

    "record_id",
    "source_system",
    "transaction_id",
    "policy_id",
    "line_of_business",
    "state",
    "transaction_type",
    "transaction_date",
    "accounting_date",
    "accounting_period",
    "premium_amount",
    "currency_code",
    "batch_id",
    "source_file_path",
    "source_file_name",
    "bronze_ingestion_timestamp"
]

missing_fact_columns = [

    column

    for column in fact_columns

    if column not in df_silver.columns
]

assert not missing_fact_columns, \
    f"Missing fact columns: {missing_fact_columns}"

print("PASS | Financial fact columns configured")


# ------------------------------------------------
# B. Select business-relevant financial attributes
# ------------------------------------------------

df_gold_fact = df_silver.select(*fact_columns)

print("PASS | Business financial attributes selected")


# ------------------------------------------------
# C. Define decimal zero for financial measures
# ------------------------------------------------

decimal_zero = F.lit(0).cast("decimal(18,2)")


# ------------------------------------------------
# D. Derive transaction-specific financial measures
# ------------------------------------------------

df_gold_fact = (

    df_gold_fact

    .withColumn(

        "new_business_premium",

        F.when(

            F.col("transaction_type") == "NEW_BUSINESS",

            F.col("premium_amount")

        ).otherwise(decimal_zero)
    )

    .withColumn(

        "renewal_premium",

        F.when(

            F.col("transaction_type") == "RENEWAL",

            F.col("premium_amount")

        ).otherwise(decimal_zero)
    )

    .withColumn(

        "endorsement_premium",

        F.when(

            F.col("transaction_type") == "ENDORSEMENT",

            F.col("premium_amount")

        ).otherwise(decimal_zero)
    )

    .withColumn(

        "cancellation_premium",

        F.when(

            F.col("transaction_type") == "CANCELLATION",

            F.col("premium_amount")

        ).otherwise(decimal_zero)
    )

    .withColumn(

        "transaction_count",

        F.lit(1).cast("long")
    )
)

print("PASS | Transaction-specific measures derived")
print("PASS | Additive transaction count derived")


# ------------------------------------------------
# E. Validate financial measure data types
# ------------------------------------------------

financial_measure_columns = [

    "premium_amount",
    "new_business_premium",
    "renewal_premium",
    "endorsement_premium",
    "cancellation_premium"
]

fact_schema = {

    field.name: field.dataType.simpleString()

    for field in df_gold_fact.schema.fields
}

for column in financial_measure_columns:

    assert fact_schema[column] == "decimal(18,2)", \
        f"Invalid financial data type: {column}"

    print(f"PASS | {column}: {fact_schema[column]}")


# ------------------------------------------------
# F. Validate transaction-level financial measures
# ------------------------------------------------

derived_premium_total = (

    F.col("new_business_premium") +

    F.col("renewal_premium") +

    F.col("endorsement_premium") +

    F.col("cancellation_premium")
)

measure_mismatches = (

    df_gold_fact

    .filter(

        ~F.col("premium_amount").eqNullSafe(
            derived_premium_total
        )
    )

    .count()
)

assert measure_mismatches == 0, \
    "Derived financial measures do not reconcile"

print("PASS | Transaction-level financial measures")


# ------------------------------------------------
# G. Validate financial fact grain
# ------------------------------------------------

fact_duplicate_keys = (

    df_gold_fact

    .groupBy(*TRANSACTION_KEYS)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert fact_duplicate_keys == 0, \
    "Duplicate Gold financial fact business keys"

print("PASS | Gold financial fact grain")


# ------------------------------------------------
# H. Calculate Gold fact financial metrics
# ------------------------------------------------

gold_fact_metrics = (

    df_gold_fact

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
        .alias("total_gwp"),

        F.sum("new_business_premium")
        .alias("total_new_business_premium"),

        F.sum("renewal_premium")
        .alias("total_renewal_premium"),

        F.sum("endorsement_premium")
        .alias("total_endorsement_premium"),

        F.sum("cancellation_premium")
        .alias("total_cancellation_premium"),

        F.sum("transaction_count")
        .alias("total_transaction_count"),

        F.countDistinct("source_file_path")
        .alias("distinct_source_files")
    )

    .first()
)


# ------------------------------------------------
# I. Validate independent financial controls
# ------------------------------------------------

assert gold_fact_metrics["total_records"] == (
    EXPECTED_RECORDS
)

assert gold_fact_metrics["unique_transactions"] == (
    EXPECTED_TRANSACTIONS
)

assert gold_fact_metrics["unique_policies"] == (
    EXPECTED_POLICIES
)

assert gold_fact_metrics["total_gwp"] == (
    EXPECTED_GWP
)

assert gold_fact_metrics["total_transaction_count"] == (
    EXPECTED_RECORDS
)

assert gold_fact_metrics["distinct_source_files"] == 12

print("PASS | Independent record count")
print("PASS | Independent transaction count")
print("PASS | Independent policy count")
print("PASS | Independent GWP")
print("PASS | Additive transaction count")
print("PASS | Source file traceability")


# ------------------------------------------------
# J. Validate original financial payload preservation
# ------------------------------------------------

df_silver_payload = df_silver.select(*fact_columns)

df_gold_payload = df_gold_fact.select(*fact_columns)

silver_minus_gold = (

    df_silver_payload

    .exceptAll(df_gold_payload)

    .count()
)

gold_minus_silver = (

    df_gold_payload

    .exceptAll(df_silver_payload)

    .count()
)

assert silver_minus_gold == 0, \
    "Silver financial payload missing from Gold"

assert gold_minus_silver == 0, \
    "Unexpected Gold financial payload"

print("PASS | Original financial payload preserved")
print("PASS | Original financial dates preserved")
print("PASS | Original source metadata preserved")


# ------------------------------------------------
# K. Reconcile derived financial measures
# ------------------------------------------------

total_derived_premium = (

    gold_fact_metrics["total_new_business_premium"] +

    gold_fact_metrics["total_renewal_premium"] +

    gold_fact_metrics["total_endorsement_premium"] +

    gold_fact_metrics["total_cancellation_premium"]
)

derived_measure_variance = (

    gold_fact_metrics["total_gwp"]

    - total_derived_premium
)

silver_gold_variance = (

    gold_fact_metrics["total_gwp"]

    - silver_metrics["total_gwp"]
)

assert derived_measure_variance == Decimal("0.00")

assert silver_gold_variance == Decimal("0.00")

print("PASS | Derived financial measure reconciliation")
print("PASS | Silver-to-Gold fact financial totals")


# ------------------------------------------------
# L. Generate transaction-type financial summary
# ------------------------------------------------

df_gold_transaction_summary = (

    df_gold_fact

    .groupBy("transaction_type")

    .agg(

        F.sum("transaction_count")
        .alias("total_transactions"),

        F.sum("premium_amount")
        .alias("total_gwp"),

        F.sum("new_business_premium")
        .alias("new_business_premium"),

        F.sum("renewal_premium")
        .alias("renewal_premium"),

        F.sum("endorsement_premium")
        .alias("endorsement_premium"),

        F.sum("cancellation_premium")
        .alias("cancellation_premium")
    )

    .orderBy("transaction_type")
)

display(df_gold_transaction_summary)


# ------------------------------------------------
# M. Display final Gold fact validation summary
# ------------------------------------------------

print("==========================================")
print("GOLD FINANCIAL FACT PREPARATION SUMMARY")
print("==========================================")

print(f"Batch ID             : {BATCH_ID}")

print("------------------------------------------")

print(
    "Total records        :",
    gold_fact_metrics["total_records"]
)

print(
    "Unique transactions  :",
    gold_fact_metrics["unique_transactions"]
)

print(
    "Unique policies      :",
    gold_fact_metrics["unique_policies"]
)

print(
    "Distinct source files:",
    gold_fact_metrics["distinct_source_files"]
)

print(
    "Gold fact columns    :",
    len(df_gold_fact.columns)
)

print("------------------------------------------")

print(
    "New business premium :",
    gold_fact_metrics["total_new_business_premium"]
)

print(
    "Renewal premium      :",
    gold_fact_metrics["total_renewal_premium"]
)

print(
    "Endorsement premium  :",
    gold_fact_metrics["total_endorsement_premium"]
)

print(
    "Cancellation premium :",
    gold_fact_metrics["total_cancellation_premium"]
)

print("------------------------------------------")

print(f"Total derived premium: {total_derived_premium}")

print(
    "Total Gold GWP       :",
    gold_fact_metrics["total_gwp"]
)

print(f"Expected GWP         : {EXPECTED_GWP}")

print("------------------------------------------")

print(f"Duplicate keys       : {fact_duplicate_keys}")
print(f"Measure mismatches   : {measure_mismatches}")
print(f"Silver minus Gold    : {silver_minus_gold}")
print(f"Gold minus Silver    : {gold_minus_silver}")

print(f"Measure variance     : {derived_measure_variance}")
print(f"Silver-Gold variance : {silver_gold_variance}")

print("==========================================")
print("GOLD FINANCIAL FACT PREPARATION: PASS")
print("Gold fact is ready for aggregation")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 4. Build Monthly GWP Aggregation
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Create a business-oriented monthly financial
# MAGIC aggregation from the validated Gold transaction
# MAGIC fact to support financial reporting, reconciliation
# MAGIC dashboards and Databricks Genie analysis.
# MAGIC
# MAGIC ### Input
# MAGIC
# MAGIC df_gold_fact
# MAGIC
# MAGIC ### Target
# MAGIC
# MAGIC insurance_genie.gold.agg_monthly_gwp
# MAGIC
# MAGIC ### Aggregation Grain
# MAGIC
# MAGIC One row per unique combination of:
# MAGIC
# MAGIC - batch_id
# MAGIC - accounting_period
# MAGIC - source_system
# MAGIC - line_of_business
# MAGIC - state
# MAGIC - transaction_type
# MAGIC - currency_code
# MAGIC
# MAGIC ### Financial Measures
# MAGIC
# MAGIC - total_gwp
# MAGIC - new_business_premium
# MAGIC - renewal_premium
# MAGIC - endorsement_premium
# MAGIC - cancellation_premium
# MAGIC - transaction_count
# MAGIC - distinct_policy_count
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC - Validate aggregation dimensions.
# MAGIC - Validate aggregation dimension completeness.
# MAGIC - Group financial transactions by seven dimensions.
# MAGIC - Calculate additive financial premium measures.
# MAGIC - Calculate transaction counts.
# MAGIC - Calculate distinct policies within each group.
# MAGIC - Validate aggregation grain uniqueness.
# MAGIC - Validate financial measure data types.
# MAGIC - Reconcile aggregated financial totals against
# MAGIC   the Gold transaction-level fact.
# MAGIC - Reconcile monthly financial totals.
# MAGIC - Reconcile source-system financial totals.
# MAGIC - Calculate aggregation compression statistics.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC - Total transactions represented: 10,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Accounting periods: 6
# MAGIC - Source systems: 2
# MAGIC - Duplicate aggregation keys: 0
# MAGIC - Financial measure mismatches: 0
# MAGIC - Monthly reconciliation exceptions: 0
# MAGIC - Source-system reconciliation exceptions: 0
# MAGIC - Total financial variance: 0.00 USD
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC Aggregation reduces the amount of data scanned
# MAGIC for recurring financial reporting queries.
# MAGIC
# MAGIC Financial measures must preserve decimal precision.
# MAGIC
# MAGIC Premium amounts must only be aggregated across
# MAGIC compatible currencies.
# MAGIC
# MAGIC Distinct policy counts are non-additive across
# MAGIC aggregation groups.
# MAGIC
# MAGIC Enterprise-wide distinct policy counts must be
# MAGIC calculated from the transaction-level fact.
# MAGIC
# MAGIC The aggregation must reconcile against the
# MAGIC transaction-level fact before publication.
# MAGIC
# MAGIC The Gold aggregation DataFrame will be persisted
# MAGIC alongside the transaction-level fact in the
# MAGIC designated Gold persistence section.

# COMMAND ----------

# 4. Build Monthly GWP Aggregation

# ------------------------------------------------
# A. Define aggregation dimensions
# ------------------------------------------------

aggregation_dimensions = [

    "batch_id",
    "accounting_period",
    "source_system",
    "line_of_business",
    "state",
    "transaction_type",
    "currency_code"
]

missing_dimensions = [

    column

    for column in aggregation_dimensions

    if column not in df_gold_fact.columns
]

assert not missing_dimensions, \
    f"Missing aggregation dimensions: {missing_dimensions}"

print("PASS | Aggregation dimensions configured")

print(
    "Aggregation dimensions:",
    len(aggregation_dimensions)
)


# ------------------------------------------------
# B. Validate aggregation dimension completeness
# ------------------------------------------------

invalid_dimension_condition = F.lit(False)

for column in aggregation_dimensions:

    invalid_dimension_condition = (

        invalid_dimension_condition |

        F.col(column).isNull() |

        (F.trim(F.col(column)) == "")
    )

invalid_dimension_records = (

    df_gold_fact

    .filter(invalid_dimension_condition)

    .count()
)

assert invalid_dimension_records == 0, \
    "Invalid aggregation dimension records"

print("PASS | Aggregation dimension completeness")


# ------------------------------------------------
# C. Build monthly GWP aggregation
# ------------------------------------------------

df_gold_monthly_gwp = (

    df_gold_fact

    .groupBy(*aggregation_dimensions)

    .agg(

        F.sum("premium_amount")
        .alias("total_gwp"),

        F.sum("new_business_premium")
        .alias("new_business_premium"),

        F.sum("renewal_premium")
        .alias("renewal_premium"),

        F.sum("endorsement_premium")
        .alias("endorsement_premium"),

        F.sum("cancellation_premium")
        .alias("cancellation_premium"),

        F.sum("transaction_count")
        .alias("transaction_count"),

        F.countDistinct("policy_id")
        .alias("distinct_policy_count")
    )
)

print("PASS | Monthly GWP aggregation created")


# ------------------------------------------------
# D. Validate aggregation grain uniqueness
# ------------------------------------------------

duplicate_aggregation_keys = (

    df_gold_monthly_gwp

    .groupBy(*aggregation_dimensions)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert duplicate_aggregation_keys == 0, \
    "Duplicate monthly aggregation keys"

print("PASS | Monthly aggregation grain")


# ------------------------------------------------
# E. Validate financial measure data types
# ------------------------------------------------

aggregation_financial_columns = [

    "total_gwp",
    "new_business_premium",
    "renewal_premium",
    "endorsement_premium",
    "cancellation_premium"
]

aggregation_schema = {

    field.name: field.dataType.simpleString()

    for field in df_gold_monthly_gwp.schema.fields
}

for column in aggregation_financial_columns:

    assert aggregation_schema[column] == (
        "decimal(28,2)"
    ), f"Invalid aggregation data type: {column}"

    print(
        f"PASS | {column}: "
        f"{aggregation_schema[column]}"
    )


# ------------------------------------------------
# F. Validate aggregated financial composition
# ------------------------------------------------

aggregated_derived_premium = (

    F.col("new_business_premium") +

    F.col("renewal_premium") +

    F.col("endorsement_premium") +

    F.col("cancellation_premium")
)

aggregation_measure_mismatches = (

    df_gold_monthly_gwp

    .filter(

        ~F.col("total_gwp").eqNullSafe(
            aggregated_derived_premium
        )
    )

    .count()
)

assert aggregation_measure_mismatches == 0, \
    "Aggregated financial measures do not reconcile"

print("PASS | Aggregated financial composition")


# ------------------------------------------------
# G. Calculate aggregation financial metrics
# ------------------------------------------------

gold_aggregation_metrics = (

    df_gold_monthly_gwp

    .agg(

        F.count("*")
        .alias("aggregation_records"),

        F.sum("transaction_count")
        .alias("total_transactions"),

        F.sum("total_gwp")
        .alias("total_gwp"),

        F.sum("new_business_premium")
        .alias("total_new_business_premium"),

        F.sum("renewal_premium")
        .alias("total_renewal_premium"),

        F.sum("endorsement_premium")
        .alias("total_endorsement_premium"),

        F.sum("cancellation_premium")
        .alias("total_cancellation_premium"),

        F.countDistinct("accounting_period")
        .alias("accounting_periods"),

        F.countDistinct("source_system")
        .alias("source_systems")
    )

    .first()
)


# ------------------------------------------------
# H. Reconcile fact-to-aggregation financial totals
# ------------------------------------------------

financial_comparison_metrics = [

    "total_gwp",
    "total_new_business_premium",
    "total_renewal_premium",
    "total_endorsement_premium",
    "total_cancellation_premium"
]

for metric in financial_comparison_metrics:

    assert gold_aggregation_metrics[metric] == (
        gold_fact_metrics[metric]
    ), f"Financial aggregation mismatch: {metric}"

    print(
        f"PASS | {metric}: "
        f"{gold_aggregation_metrics[metric]}"
    )

assert gold_aggregation_metrics["total_transactions"] == (
    gold_fact_metrics["total_records"]
)

assert gold_aggregation_metrics["total_transactions"] == (
    EXPECTED_TRANSACTIONS
)

assert gold_aggregation_metrics["total_gwp"] == (
    EXPECTED_GWP
)

assert gold_aggregation_metrics["accounting_periods"] == 6

assert gold_aggregation_metrics["source_systems"] == 2

print("PASS | Aggregated transaction count")
print("PASS | Independent source financial controls")
print("PASS | Accounting period coverage")
print("PASS | Source-system coverage")


# ------------------------------------------------
# I. Define reusable financial reconciliation
# ------------------------------------------------

def reconcile_fact_to_aggregation(
    dimensions,
    reconciliation_name
):

    df_fact_summary = (

        df_gold_fact

        .groupBy(*dimensions)

        .agg(

            F.sum("transaction_count")
            .alias("fact_transactions"),

            F.sum("premium_amount")
            .alias("fact_gwp")
        )
    )

    df_aggregation_summary = (

        df_gold_monthly_gwp

        .groupBy(*dimensions)

        .agg(

            F.sum("transaction_count")
            .alias("aggregation_transactions"),

            F.sum("total_gwp")
            .alias("aggregation_gwp")
        )
    )

    df_reconciliation = (

        df_fact_summary

        .join(

            df_aggregation_summary,

            dimensions,

            "full_outer"
        )

        .withColumn(

            "transaction_variance",

            F.coalesce(
                F.col("aggregation_transactions"),
                F.lit(0)
            ) -

            F.coalesce(
                F.col("fact_transactions"),
                F.lit(0)
            )
        )

        .withColumn(

            "gwp_variance",

            F.coalesce(
                F.col("aggregation_gwp"),
                F.lit(0)
            ) -

            F.coalesce(
                F.col("fact_gwp"),
                F.lit(0)
            )
        )

        .withColumn(

            "reconciliation_status",

            F.when(

                F.col("fact_transactions").isNotNull() &

                F.col(
                    "aggregation_transactions"
                ).isNotNull() &

                (F.col("transaction_variance") == 0) &

                (F.col("gwp_variance") == 0),

                F.lit("PASS")

            ).otherwise(F.lit("FAIL"))
        )
    )

    exception_count = (

        df_reconciliation

        .filter(
            F.col("reconciliation_status") == "FAIL"
        )

        .count()
    )

    assert exception_count == 0, \
        f"{reconciliation_name} reconciliation failed"

    print(
        f"PASS | {reconciliation_name} reconciliation"
    )

    print(
        f"       Exceptions: {exception_count}"
    )

    return df_reconciliation, exception_count


# ------------------------------------------------
# J. Perform monthly financial reconciliation
# ------------------------------------------------

(
    df_monthly_reconciliation,
    monthly_exception_count

) = reconcile_fact_to_aggregation(

    [
        "batch_id",
        "accounting_period",
        "currency_code"
    ],

    "Monthly financial"
)

display(

    df_monthly_reconciliation

    .orderBy("accounting_period")
)


# ------------------------------------------------
# K. Perform source-system financial reconciliation
# ------------------------------------------------

(
    df_source_aggregation_reconciliation,
    source_aggregation_exception_count

) = reconcile_fact_to_aggregation(

    [
        "batch_id",
        "source_system",
        "currency_code"
    ],

    "Source-system financial"
)

display(

    df_source_aggregation_reconciliation

    .orderBy("source_system")
)


# ------------------------------------------------
# L. Calculate aggregation compression statistics
# ------------------------------------------------

fact_record_count = (
    gold_fact_metrics["total_records"]
)

aggregation_record_count = (
    gold_aggregation_metrics["aggregation_records"]
)

assert aggregation_record_count > 0

assert aggregation_record_count <= fact_record_count

records_reduced = (

    fact_record_count

    - aggregation_record_count
)

row_reduction_percentage = (

    records_reduced

    / fact_record_count

) * 100

compression_ratio = (

    fact_record_count

    / aggregation_record_count
)

print("PASS | Aggregation compression calculated")


# ------------------------------------------------
# M. Calculate final financial variance
# ------------------------------------------------

aggregation_gwp_variance = (

    gold_aggregation_metrics["total_gwp"]

    - gold_fact_metrics["total_gwp"]
)

assert aggregation_gwp_variance == Decimal("0.00")

print("PASS | Zero financial aggregation variance")


# ------------------------------------------------
# N. Display sample monthly financial aggregation
# ------------------------------------------------

display(

    df_gold_monthly_gwp

    .orderBy(

        "accounting_period",
        "source_system",
        "line_of_business",
        "state",
        "transaction_type"
    )

    .limit(20)
)


# ------------------------------------------------
# O. Display final aggregation summary
# ------------------------------------------------

print("==========================================")
print("MONTHLY GWP AGGREGATION SUMMARY")
print("==========================================")

print(f"Batch ID            : {BATCH_ID}")

print("------------------------------------------")

print(f"Fact records        : {fact_record_count}")

print(
    "Aggregation records :",
    aggregation_record_count
)

print(f"Records reduced     : {records_reduced}")

print(
    f"Row reduction       : "
    f"{row_reduction_percentage:.2f}%"
)

print(
    f"Compression ratio   : "
    f"{compression_ratio:.2f}:1"
)

print(
    "Aggregation columns :",
    len(df_gold_monthly_gwp.columns)
)

print("------------------------------------------")

print(
    "Transactions        :",
    gold_aggregation_metrics["total_transactions"]
)

print(
    "Accounting periods  :",
    gold_aggregation_metrics["accounting_periods"]
)

print(
    "Source systems      :",
    gold_aggregation_metrics["source_systems"]
)

print("------------------------------------------")

print(
    "New business premium:",
    gold_aggregation_metrics[
        "total_new_business_premium"
    ]
)

print(
    "Renewal premium     :",
    gold_aggregation_metrics[
        "total_renewal_premium"
    ]
)

print(
    "Endorsement premium :",
    gold_aggregation_metrics[
        "total_endorsement_premium"
    ]
)

print(
    "Cancellation premium:",
    gold_aggregation_metrics[
        "total_cancellation_premium"
    ]
)

print("------------------------------------------")

print(
    "Fact GWP            :",
    gold_fact_metrics["total_gwp"]
)

print(
    "Aggregation GWP     :",
    gold_aggregation_metrics["total_gwp"]
)

print(f"Expected GWP        : {EXPECTED_GWP}")

print(
    "GWP variance        :",
    aggregation_gwp_variance
)

print("------------------------------------------")

print(
    "Invalid dimensions  :",
    invalid_dimension_records
)

print(
    "Duplicate group keys:",
    duplicate_aggregation_keys
)

print(
    "Measure mismatches  :",
    aggregation_measure_mismatches
)

print(
    "Monthly exceptions  :",
    monthly_exception_count
)

print(
    "Source exceptions   :",
    source_aggregation_exception_count
)

print("==========================================")
print("MONTHLY GWP AGGREGATION: PASS")
print("Both Gold data products ready for persistence")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 5. Persist Gold Delta Tables
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Persist the validated Gold transaction-level
# MAGIC financial fact and monthly GWP aggregation
# MAGIC as Unity Catalog managed Delta tables.
# MAGIC
# MAGIC ### Input DataFrames
# MAGIC
# MAGIC - df_gold_fact
# MAGIC - df_gold_monthly_gwp
# MAGIC
# MAGIC ### Target Tables
# MAGIC
# MAGIC - insurance_genie.gold.fact_premium_transactions
# MAGIC - insurance_genie.gold.agg_monthly_gwp
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC - Validate the financial batch scope.
# MAGIC - Validate the financial totals before writing.
# MAGIC - Create managed Delta tables if they do not exist.
# MAGIC - Validate source and target schemas.
# MAGIC - Persist the selected financial batch using
# MAGIC   Delta replaceWhere.
# MAGIC - Preserve records belonging to other batches.
# MAGIC - Read the persistent Gold tables.
# MAGIC - Validate persisted record counts.
# MAGIC - Validate persisted transaction counts.
# MAGIC - Validate persisted financial totals.
# MAGIC - Validate transaction and aggregation grain.
# MAGIC - Capture Delta operation history.
# MAGIC - Display the final persistence summary.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC - Gold transaction fact successfully persisted.
# MAGIC - Gold monthly aggregation successfully persisted.
# MAGIC - Total financial transactions: 10,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Duplicate transaction keys: 0
# MAGIC - Duplicate aggregation keys: 0
# MAGIC - Financial variance: 0.00 USD
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC Gold tables are business-oriented data products
# MAGIC consumed by reporting and analytical applications.
# MAGIC
# MAGIC Batch-scoped replacement supports controlled
# MAGIC reprocessing without duplicating financial data.
# MAGIC
# MAGIC The incoming DataFrame must contain the complete
# MAGIC authoritative data for the selected batch.
# MAGIC
# MAGIC The replaceWhere predicate restricts replacement
# MAGIC to the designated financial batch.
# MAGIC
# MAGIC Each Delta table write is individually atomic.
# MAGIC However, publishing multiple Delta tables does
# MAGIC not automatically provide cross-table atomicity.
# MAGIC
# MAGIC Production orchestration must prevent consumers
# MAGIC from accessing an incompletely published batch.
# MAGIC
# MAGIC Financial publication must occur only after
# MAGIC successful reconciliation and validation.
# MAGIC
# MAGIC Distinct policy counts must not be summed across
# MAGIC aggregation groups.

# COMMAND ----------

# 5. Persist Gold Delta Tables

# ------------------------------------------------
# A. Define persistent Gold target tables
# ------------------------------------------------

GOLD_FACT_TABLE = (
    "insurance_genie.gold.fact_premium_transactions"
)

GOLD_AGG_TABLE = (
    "insurance_genie.gold.agg_monthly_gwp"
)

print("==========================================")
print("GOLD PERSISTENCE CONFIGURATION")
print("==========================================")

print("Fact table        :", GOLD_FACT_TABLE)
print("Aggregation table :", GOLD_AGG_TABLE)
print("Batch ID          :", BATCH_ID)
print("Expected GWP      :", EXPECTED_GWP)


# ------------------------------------------------
# B. Validate selected financial batch
# ------------------------------------------------

for dataframe, name in [

    (df_gold_fact, "Gold fact"),

    (df_gold_monthly_gwp, "Gold aggregation")
]:

    invalid_batch_records = (

        dataframe

        .filter(

            F.col("batch_id").isNull() |

            (F.col("batch_id") != BATCH_ID)
        )

        .count()
    )

    assert invalid_batch_records == 0, \
        f"Invalid financial batch: {name}"

    print(f"PASS | Financial batch scope: {name}")


# ------------------------------------------------
# C. Validate financial totals before persistence
# ------------------------------------------------

assert gold_fact_metrics["total_records"] == (
    EXPECTED_TRANSACTIONS
)

assert gold_fact_metrics["total_gwp"] == (
    EXPECTED_GWP
)

assert gold_aggregation_metrics["total_transactions"] == (
    EXPECTED_TRANSACTIONS
)

assert gold_aggregation_metrics["total_gwp"] == (
    EXPECTED_GWP
)

print("PASS | Pre-write fact financial controls")
print("PASS | Pre-write aggregation financial controls")


# ------------------------------------------------
# D. Register temporary persistence views
# ------------------------------------------------

df_gold_fact.createOrReplaceTempView(
    "vw_gold_fact_write_source"
)

df_gold_monthly_gwp.createOrReplaceTempView(
    "vw_gold_aggregation_write_source"
)

print("PASS | Gold persistence views registered")


# ------------------------------------------------
# E. Create managed Gold transaction fact
# ------------------------------------------------

spark.sql(f"""

    CREATE TABLE IF NOT EXISTS {GOLD_FACT_TABLE}

    USING DELTA

    COMMENT 'Transaction-level premium financial fact
    supporting financial reconciliation and Genie analysis'

    AS

    SELECT *

    FROM vw_gold_fact_write_source

    WHERE 1 = 0

""")

print("PASS | Managed Gold fact table available")


# ------------------------------------------------
# F. Create managed Gold monthly aggregation
# ------------------------------------------------

spark.sql(f"""

    CREATE TABLE IF NOT EXISTS {GOLD_AGG_TABLE}

    USING DELTA

    COMMENT 'Monthly GWP aggregation by financial batch,
    accounting period, source system, line of business,
    state, transaction type and currency'

    AS

    SELECT *

    FROM vw_gold_aggregation_write_source

    WHERE 1 = 0

""")

print("PASS | Managed Gold aggregation table available")


# ------------------------------------------------
# G. Validate persistent target schemas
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
    df_gold_fact,
    GOLD_FACT_TABLE
)

validate_target_schema(
    df_gold_monthly_gwp,
    GOLD_AGG_TABLE
)


# ------------------------------------------------
# H. Define batch-scoped replacement predicate
# ------------------------------------------------

gold_batch_predicate = (
    f"batch_id = '{BATCH_ID}'"
)

print("==========================================")
print("GOLD BATCH REPLACEMENT PREDICATE")
print("==========================================")

print(gold_batch_predicate)


# ------------------------------------------------
# I. Persist Gold transaction-level fact
# ------------------------------------------------

print("==========================================")
print("PERSISTING GOLD TRANSACTION FACT")
print("==========================================")

(

    df_gold_fact.write

    .format("delta")

    .mode("overwrite")

    .option(
        "replaceWhere",
        gold_batch_predicate
    )

    .saveAsTable(GOLD_FACT_TABLE)
)

print("PASS | Gold transaction fact persisted")


# ------------------------------------------------
# J. Persist Gold monthly GWP aggregation
# ------------------------------------------------

print("==========================================")
print("PERSISTING GOLD MONTHLY AGGREGATION")
print("==========================================")

(

    df_gold_monthly_gwp.write

    .format("delta")

    .mode("overwrite")

    .option(
        "replaceWhere",
        gold_batch_predicate
    )

    .saveAsTable(GOLD_AGG_TABLE)
)

print("PASS | Gold monthly aggregation persisted")


# ------------------------------------------------
# K. Read persistent Gold tables
# ------------------------------------------------

df_persisted_gold_fact = (

    spark.table(GOLD_FACT_TABLE)

    .filter(
        F.col("batch_id") == BATCH_ID
    )
)

df_persisted_gold_agg = (

    spark.table(GOLD_AGG_TABLE)

    .filter(
        F.col("batch_id") == BATCH_ID
    )
)

print("PASS | Persistent Gold fact readable")
print("PASS | Persistent Gold aggregation readable")


# ------------------------------------------------
# L. Calculate persisted fact financial metrics
# ------------------------------------------------

persisted_gold_fact_metrics = (

    df_persisted_gold_fact

    .agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct(
            "source_system",
            "transaction_id"
        )
        .alias("unique_transactions"),

        F.countDistinct("policy_id")
        .alias("unique_policies"),

        F.sum("transaction_count")
        .alias("total_transactions"),

        F.sum("premium_amount")
        .alias("total_gwp")
    )

    .first()
)


# ------------------------------------------------
# M. Calculate persisted aggregation metrics
# ------------------------------------------------

persisted_gold_agg_metrics = (

    df_persisted_gold_agg

    .agg(

        F.count("*")
        .alias("aggregation_records"),

        F.sum("transaction_count")
        .alias("total_transactions"),

        F.sum("total_gwp")
        .alias("total_gwp"),

        F.countDistinct("accounting_period")
        .alias("accounting_periods"),

        F.countDistinct("source_system")
        .alias("source_systems")
    )

    .first()
)


# ------------------------------------------------
# N. Validate persisted fact financial controls
# ------------------------------------------------

assert persisted_gold_fact_metrics["total_records"] == (
    EXPECTED_TRANSACTIONS
)

assert persisted_gold_fact_metrics["unique_transactions"] == (
    EXPECTED_TRANSACTIONS
)

assert persisted_gold_fact_metrics["unique_policies"] == (
    4000
)

assert persisted_gold_fact_metrics["total_transactions"] == (
    EXPECTED_TRANSACTIONS
)

assert persisted_gold_fact_metrics["total_gwp"] == (
    EXPECTED_GWP
)

print("PASS | Persisted fact record count")
print("PASS | Persisted fact unique transactions")
print("PASS | Persisted fact unique policies")
print("PASS | Persisted fact transaction count")
print("PASS | Persisted fact financial totals")


# ------------------------------------------------
# O. Validate persisted aggregation controls
# ------------------------------------------------

assert persisted_gold_agg_metrics["aggregation_records"] == (
    gold_aggregation_metrics["aggregation_records"]
)

assert persisted_gold_agg_metrics["total_transactions"] == (
    EXPECTED_TRANSACTIONS
)

assert persisted_gold_agg_metrics["total_gwp"] == (
    EXPECTED_GWP
)

assert persisted_gold_agg_metrics["accounting_periods"] == 6

assert persisted_gold_agg_metrics["source_systems"] == 2

print("PASS | Persisted aggregation record count")
print("PASS | Persisted aggregation transaction count")
print("PASS | Persisted aggregation financial totals")
print("PASS | Persisted accounting period coverage")
print("PASS | Persisted source-system coverage")


# ------------------------------------------------
# P. Validate persisted business grain
# ------------------------------------------------

persisted_fact_duplicate_keys = (

    df_persisted_gold_fact

    .groupBy(*TRANSACTION_KEYS)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

persisted_agg_duplicate_keys = (

    df_persisted_gold_agg

    .groupBy(*aggregation_dimensions)

    .count()

    .filter(F.col("count") > 1)

    .count()
)

assert persisted_fact_duplicate_keys == 0, \
    "Duplicate persisted Gold fact keys"

assert persisted_agg_duplicate_keys == 0, \
    "Duplicate persisted Gold aggregation keys"

print("PASS | Persistent fact business grain")
print("PASS | Persistent aggregation grain")


# ------------------------------------------------
# Q. Calculate persisted financial variance
# ------------------------------------------------

persisted_fact_variance = (

    persisted_gold_fact_metrics["total_gwp"]

    - EXPECTED_GWP
)

persisted_agg_variance = (

    persisted_gold_agg_metrics["total_gwp"]

    - EXPECTED_GWP
)

persisted_fact_agg_variance = (

    persisted_gold_agg_metrics["total_gwp"]

    - persisted_gold_fact_metrics["total_gwp"]
)

assert persisted_fact_variance == Decimal("0.00")

assert persisted_agg_variance == Decimal("0.00")

assert persisted_fact_agg_variance == Decimal("0.00")

print("PASS | Zero persisted fact variance")
print("PASS | Zero persisted aggregation variance")
print("PASS | Zero fact-to-aggregation variance")


# ------------------------------------------------
# R. Capture Delta table operation history
# ------------------------------------------------

gold_fact_history = (

    spark.sql(f"""
        DESCRIBE HISTORY {GOLD_FACT_TABLE}
    """)

    .orderBy(F.col("version").desc())

    .first()
)

gold_agg_history = (

    spark.sql(f"""
        DESCRIBE HISTORY {GOLD_AGG_TABLE}
    """)

    .orderBy(F.col("version").desc())

    .first()
)

print("PASS | Gold fact Delta history captured")
print("PASS | Gold aggregation Delta history captured")


# ------------------------------------------------
# S. Display final persistence summary
# ------------------------------------------------

print("==========================================")
print("GOLD DELTA PERSISTENCE SUMMARY")
print("==========================================")

print("Batch ID           :", BATCH_ID)

print("------------------------------------------")

print("Fact table         :", GOLD_FACT_TABLE)

print(
    "Fact Delta version :",
    gold_fact_history["version"]
)

print(
    "Fact operation     :",
    gold_fact_history["operation"]
)

print(
    "Fact records       :",
    persisted_gold_fact_metrics["total_records"]
)

print(
    "Unique transactions:",
    persisted_gold_fact_metrics["unique_transactions"]
)

print(
    "Unique policies    :",
    persisted_gold_fact_metrics["unique_policies"]
)

print(
    "Fact GWP           :",
    persisted_gold_fact_metrics["total_gwp"]
)

print("------------------------------------------")

print("Aggregation table  :", GOLD_AGG_TABLE)

print(
    "Agg Delta version  :",
    gold_agg_history["version"]
)

print(
    "Agg operation      :",
    gold_agg_history["operation"]
)

print(
    "Aggregation records:",
    persisted_gold_agg_metrics["aggregation_records"]
)

print(
    "Transactions       :",
    persisted_gold_agg_metrics["total_transactions"]
)

print(
    "Aggregation GWP    :",
    persisted_gold_agg_metrics["total_gwp"]
)

print("------------------------------------------")

print("Expected GWP       :", EXPECTED_GWP)

print("Fact variance      :", persisted_fact_variance)

print("Agg variance       :", persisted_agg_variance)

print("Fact-to-agg variance:", persisted_fact_agg_variance)

print("------------------------------------------")

print(
    "Duplicate fact keys:",
    persisted_fact_duplicate_keys
)

print(
    "Duplicate agg keys :",
    persisted_agg_duplicate_keys
)

print("==========================================")
print("GOLD DELTA PERSISTENCE: PASS")
print("Both persistent Gold tables are available")
print("Ready for Silver-to-Gold reconciliation")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 6. Perform Silver-to-Gold Financial Reconciliation
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Independently reconcile persistent Silver financial
# MAGIC transactions against the persistent Gold transaction
# MAGIC fact and monthly GWP aggregation.
# MAGIC
# MAGIC ### Input Tables
# MAGIC
# MAGIC - insurance_genie.silver.premium_transactions
# MAGIC - insurance_genie.gold.fact_premium_transactions
# MAGIC - insurance_genie.gold.agg_monthly_gwp
# MAGIC
# MAGIC ### Reconciliation A - Transaction Level
# MAGIC
# MAGIC Compare Silver and Gold fact records using the
# MAGIC composite business transaction key:
# MAGIC
# MAGIC - source_system
# MAGIC - transaction_id
# MAGIC
# MAGIC Use a full outer join to identify:
# MAGIC
# MAGIC - Missing transactions
# MAGIC - Unexpected transactions
# MAGIC - Premium amount mismatches
# MAGIC - Accounting period mismatches
# MAGIC - Financial attribute mismatches
# MAGIC
# MAGIC Calculate net and absolute premium variances.
# MAGIC
# MAGIC ### Reconciliation B - Aggregation Level
# MAGIC
# MAGIC Independently aggregate Silver transactions using:
# MAGIC
# MAGIC - batch_id
# MAGIC - accounting_period
# MAGIC - source_system
# MAGIC - line_of_business
# MAGIC - state
# MAGIC - transaction_type
# MAGIC - currency_code
# MAGIC
# MAGIC Compare the independently calculated Silver
# MAGIC aggregation against the persistent Gold aggregation.
# MAGIC
# MAGIC Validate:
# MAGIC
# MAGIC - Aggregation group completeness
# MAGIC - Transaction counts
# MAGIC - Total GWP
# MAGIC - New business premium
# MAGIC - Renewal premium
# MAGIC - Endorsement premium
# MAGIC - Cancellation premium
# MAGIC - Distinct policy counts within each group
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC - Matched transactions: 10,000
# MAGIC - Matched aggregation groups: 479
# MAGIC - Missing transactions: 0
# MAGIC - Unexpected transactions: 0
# MAGIC - Premium mismatches: 0
# MAGIC - Accounting period mismatches: 0
# MAGIC - Financial attribute mismatches: 0
# MAGIC - Aggregation exceptions: 0
# MAGIC - Net premium variance: 0.00 USD
# MAGIC - Absolute premium variance: 0.00 USD
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC Financial reconciliation must compare records
# MAGIC at equivalent business grains.
# MAGIC
# MAGIC A zero net financial variance does not guarantee
# MAGIC that individual transactions are correct.
# MAGIC
# MAGIC Absolute variance helps detect offsetting
# MAGIC financial discrepancies.
# MAGIC
# MAGIC Full outer joins identify missing and unexpected
# MAGIC records on both sides of a reconciliation.
# MAGIC
# MAGIC Business keys must be unique before reconciliation
# MAGIC to prevent join multiplication.
# MAGIC
# MAGIC Financial comparisons must preserve decimal
# MAGIC precision and currency boundaries.
# MAGIC
# MAGIC Distinct policy counts must be compared within
# MAGIC the same aggregation grain.
# MAGIC
# MAGIC The reconciliation calculations are deterministic
# MAGIC and automated through PySpark.
# MAGIC
# MAGIC Genie will later support dynamic financial
# MAGIC investigation using governed financial data.

# COMMAND ----------

# 6. Perform Silver-to-Gold Financial Reconciliation

# ------------------------------------------------
# A. Read persistent financial tables
# ------------------------------------------------

df_recon_silver = (

    spark.table(
        "insurance_genie.silver.premium_transactions"
    )

    .filter(F.col("batch_id") == BATCH_ID)
)

df_recon_gold_fact = (

    spark.table(GOLD_FACT_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

df_recon_gold_agg = (

    spark.table(GOLD_AGG_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

print("PASS | Persistent Silver table readable")
print("PASS | Persistent Gold fact readable")
print("PASS | Persistent Gold aggregation readable")


# ------------------------------------------------
# B. Validate reconciliation key uniqueness
# ------------------------------------------------

def validate_reconciliation_keys(
    dataframe,
    keys,
    name
):

    invalid_condition = F.lit(False)

    for column in keys:

        invalid_condition = (

            invalid_condition |

            F.col(column).isNull() |

            (F.trim(F.col(column)) == "")
        )

    invalid_keys = (

        dataframe

        .filter(invalid_condition)

        .count()
    )

    duplicate_keys = (

        dataframe

        .groupBy(*keys)

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    assert invalid_keys == 0, \
        f"Invalid reconciliation keys: {name}"

    assert duplicate_keys == 0, \
        f"Duplicate reconciliation keys: {name}"

    print(f"PASS | Reconciliation keys: {name}")


validate_reconciliation_keys(

    df_recon_silver,

    TRANSACTION_KEYS,

    "Silver transactions"
)

validate_reconciliation_keys(

    df_recon_gold_fact,

    TRANSACTION_KEYS,

    "Gold fact"
)

validate_reconciliation_keys(

    df_recon_gold_agg,

    aggregation_dimensions,

    "Gold aggregation"
)


# ------------------------------------------------
# C. Define financial comparison attributes
# ------------------------------------------------

financial_attributes = [

    "policy_id",
    "line_of_business",
    "state",
    "transaction_type",
    "transaction_date",
    "accounting_date",
    "currency_code"
]

comparison_columns = [

    "premium_amount",
    "accounting_period"

] + financial_attributes

for column in comparison_columns:

    assert column in df_recon_silver.columns

    assert column in df_recon_gold_fact.columns

print("PASS | Financial comparison attributes")


# ------------------------------------------------
# D. Prepare Silver reconciliation projection
# ------------------------------------------------

df_silver_comparison = (

    df_recon_silver

    .select(

        *TRANSACTION_KEYS,

        F.lit(1).alias("silver_present"),

        *[

            F.col(column).alias(
                f"silver_{column}"
            )

            for column in comparison_columns
        ]
    )
)


# ------------------------------------------------
# E. Prepare Gold reconciliation projection
# ------------------------------------------------

df_gold_comparison = (

    df_recon_gold_fact

    .select(

        *TRANSACTION_KEYS,

        F.lit(1).alias("gold_present"),

        *[

            F.col(column).alias(
                f"gold_{column}"
            )

            for column in comparison_columns
        ]
    )
)

print("PASS | Transaction comparison projections")


# ------------------------------------------------
# F. Perform full outer transaction reconciliation
# ------------------------------------------------

df_silver_gold_reconciliation = (

    df_silver_comparison

    .join(

        df_gold_comparison,

        TRANSACTION_KEYS,

        "full_outer"
    )
)

print("PASS | Full outer transaction comparison")


# ------------------------------------------------
# G. Construct financial mismatch conditions
# ------------------------------------------------

both_present = (

    F.col("silver_present").isNotNull() &

    F.col("gold_present").isNotNull()
)

attribute_mismatch_condition = F.lit(False)

for column in financial_attributes:

    attribute_mismatch_condition = (

        attribute_mismatch_condition |

        ~F.col(
            f"silver_{column}"
        ).eqNullSafe(

            F.col(f"gold_{column}")
        )
    )


# ------------------------------------------------
# H. Classify transaction discrepancies
# ------------------------------------------------

df_silver_gold_reconciliation = (

    df_silver_gold_reconciliation

    .withColumn(

        "missing_transaction",

        F.col("gold_present").isNull()
    )

    .withColumn(

        "unexpected_transaction",

        F.col("silver_present").isNull()
    )

    .withColumn(

        "premium_mismatch",

        both_present &

        ~F.col("silver_premium_amount")
        .eqNullSafe(
            F.col("gold_premium_amount")
        )
    )

    .withColumn(

        "period_mismatch",

        both_present &

        ~F.col("silver_accounting_period")
        .eqNullSafe(
            F.col("gold_accounting_period")
        )
    )

    .withColumn(

        "attribute_mismatch",

        both_present &

        attribute_mismatch_condition
    )

    .withColumn(

        "premium_variance",

        F.coalesce(

            F.col("gold_premium_amount"),

            F.lit(0).cast("decimal(18,2)")

        ) -

        F.coalesce(

            F.col("silver_premium_amount"),

            F.lit(0).cast("decimal(18,2)")
        )
    )

    .withColumn(

        "absolute_premium_variance",

        F.abs("premium_variance")
    )

    .withColumn(

        "reconciliation_status",

        F.when(

            F.col("missing_transaction") |

            F.col("unexpected_transaction") |

            F.col("premium_mismatch") |

            F.col("period_mismatch") |

            F.col("attribute_mismatch"),

            F.lit("FAIL")

        ).otherwise(F.lit("PASS"))
    )
)

print("PASS | Transaction discrepancy classification")


# ------------------------------------------------
# I. Calculate transaction reconciliation metrics
# ------------------------------------------------

transaction_recon_metrics = (

    df_silver_gold_reconciliation

    .agg(

        F.sum(

            F.when(
                both_present, 1
            ).otherwise(0)

        ).alias("matched_transactions"),

        F.sum(
            F.col("missing_transaction").cast("long")
        ).alias("missing_transactions"),

        F.sum(
            F.col("unexpected_transaction").cast("long")
        ).alias("unexpected_transactions"),

        F.sum(
            F.col("premium_mismatch").cast("long")
        ).alias("premium_mismatches"),

        F.sum(
            F.col("period_mismatch").cast("long")
        ).alias("period_mismatches"),

        F.sum(
            F.col("attribute_mismatch").cast("long")
        ).alias("attribute_mismatches"),

        F.sum("premium_variance")
        .alias("net_premium_variance"),

        F.sum("absolute_premium_variance")
        .alias("absolute_premium_variance"),

        F.sum(

            F.when(

                F.col("reconciliation_status") == "FAIL",

                1

            ).otherwise(0)

        ).alias("exception_count")
    )

    .first()
)

df_silver_gold_exceptions = (

    df_silver_gold_reconciliation

    .filter(
        F.col("reconciliation_status") == "FAIL"
    )
)

display(df_silver_gold_exceptions)


# ------------------------------------------------
# J. Independently aggregate Silver transactions
# ------------------------------------------------

df_silver_expected_aggregation = (

    df_recon_silver

    .groupBy(*aggregation_dimensions)

    .agg(

        F.sum("premium_amount")
        .alias("total_gwp"),

        F.sum(

            F.when(

                F.col("transaction_type") == "NEW_BUSINESS",

                F.col("premium_amount")

            ).otherwise(
                F.lit(0).cast("decimal(18,2)")
            )

        ).alias("new_business_premium"),

        F.sum(

            F.when(

                F.col("transaction_type") == "RENEWAL",

                F.col("premium_amount")

            ).otherwise(
                F.lit(0).cast("decimal(18,2)")
            )

        ).alias("renewal_premium"),

        F.sum(

            F.when(

                F.col("transaction_type") == "ENDORSEMENT",

                F.col("premium_amount")

            ).otherwise(
                F.lit(0).cast("decimal(18,2)")
            )

        ).alias("endorsement_premium"),

        F.sum(

            F.when(

                F.col("transaction_type") == "CANCELLATION",

                F.col("premium_amount")

            ).otherwise(
                F.lit(0).cast("decimal(18,2)")
            )

        ).alias("cancellation_premium"),

        F.count("*")
        .alias("transaction_count"),

        F.countDistinct("policy_id")
        .alias("distinct_policy_count")
    )
)

print("PASS | Independent Silver aggregation created")

validate_reconciliation_keys(

    df_silver_expected_aggregation,

    aggregation_dimensions,

    "Independent Silver aggregation"
)


# ------------------------------------------------
# K. Define aggregation comparison measures
# ------------------------------------------------

aggregation_measures = [

    "total_gwp",
    "new_business_premium",
    "renewal_premium",
    "endorsement_premium",
    "cancellation_premium",
    "transaction_count",
    "distinct_policy_count"
]


# ------------------------------------------------
# L. Prepare expected and actual aggregations
# ------------------------------------------------

df_expected_agg_comparison = (

    df_silver_expected_aggregation

    .select(

        *aggregation_dimensions,

        F.lit(1).alias("expected_present"),

        *[

            F.col(column).alias(
                f"expected_{column}"
            )

            for column in aggregation_measures
        ]
    )
)

df_actual_agg_comparison = (

    df_recon_gold_agg

    .select(

        *aggregation_dimensions,

        F.lit(1).alias("actual_present"),

        *[

            F.col(column).alias(
                f"actual_{column}"
            )

            for column in aggregation_measures
        ]
    )
)


# ------------------------------------------------
# M. Compare at the complete aggregation grain
# ------------------------------------------------

df_gold_aggregation_reconciliation = (

    df_expected_agg_comparison

    .join(

        df_actual_agg_comparison,

        aggregation_dimensions,

        "full_outer"
    )
)

both_groups_present = (

    F.col("expected_present").isNotNull() &

    F.col("actual_present").isNotNull()
)

measure_mismatch_condition = F.lit(False)

for column in aggregation_measures:

    measure_mismatch_condition = (

        measure_mismatch_condition |

        ~F.col(
            f"expected_{column}"
        ).eqNullSafe(

            F.col(f"actual_{column}")
        )
    )


# ------------------------------------------------
# N. Classify aggregation discrepancies
# ------------------------------------------------

df_gold_aggregation_reconciliation = (

    df_gold_aggregation_reconciliation

    .withColumn(

        "missing_group",

        F.col("actual_present").isNull()
    )

    .withColumn(

        "unexpected_group",

        F.col("expected_present").isNull()
    )

    .withColumn(

        "measure_mismatch",

        both_groups_present &

        measure_mismatch_condition
    )

    .withColumn(

        "transaction_variance",

        F.coalesce(
            F.col("actual_transaction_count"),
            F.lit(0)
        ) -

        F.coalesce(
            F.col("expected_transaction_count"),
            F.lit(0)
        )
    )

    .withColumn(

        "gwp_variance",

        F.coalesce(
            F.col("actual_total_gwp"),
            F.lit(0).cast("decimal(28,2)")
        ) -

        F.coalesce(
            F.col("expected_total_gwp"),
            F.lit(0).cast("decimal(28,2)")
        )
    )

    .withColumn(

        "absolute_gwp_variance",

        F.abs("gwp_variance")
    )

    .withColumn(

        "reconciliation_status",

        F.when(

            F.col("missing_group") |

            F.col("unexpected_group") |

            F.col("measure_mismatch"),

            F.lit("FAIL")

        ).otherwise(F.lit("PASS"))
    )
)

print("PASS | Aggregation discrepancy classification")


# ------------------------------------------------
# O. Calculate aggregation reconciliation metrics
# ------------------------------------------------

aggregation_recon_metrics = (

    df_gold_aggregation_reconciliation

    .agg(

        F.sum(

            F.when(
                both_groups_present, 1
            ).otherwise(0)

        ).alias("matched_groups"),

        F.sum(
            F.col("missing_group").cast("long")
        ).alias("missing_groups"),

        F.sum(
            F.col("unexpected_group").cast("long")
        ).alias("unexpected_groups"),

        F.sum(
            F.col("measure_mismatch").cast("long")
        ).alias("measure_mismatches"),

        F.sum("transaction_variance")
        .alias("transaction_variance"),

        F.sum("gwp_variance")
        .alias("net_gwp_variance"),

        F.sum("absolute_gwp_variance")
        .alias("absolute_gwp_variance"),

        F.sum(

            F.when(

                F.col("reconciliation_status") == "FAIL",

                1

            ).otherwise(0)

        ).alias("exception_count")
    )

    .first()
)

df_gold_aggregation_exceptions = (

    df_gold_aggregation_reconciliation

    .filter(
        F.col("reconciliation_status") == "FAIL"
    )
)

display(df_gold_aggregation_exceptions)


# ------------------------------------------------
# P. Display transaction reconciliation summary
# ------------------------------------------------

print("==========================================")
print("SILVER-TO-GOLD FACT RECONCILIATION")
print("==========================================")

for metric, value in (
    transaction_recon_metrics.asDict().items()
):

    print(f"{metric:28}: {value}")


# ------------------------------------------------
# Q. Display aggregation reconciliation summary
# ------------------------------------------------

print("==========================================")
print("SILVER-TO-GOLD AGGREGATION RECONCILIATION")
print("==========================================")

for metric, value in (
    aggregation_recon_metrics.asDict().items()
):

    print(f"{metric:28}: {value}")


# ------------------------------------------------
# R. Validate transaction reconciliation
# ------------------------------------------------

assert transaction_recon_metrics[
    "matched_transactions"
] == EXPECTED_TRANSACTIONS

for metric in [

    "missing_transactions",
    "unexpected_transactions",
    "premium_mismatches",
    "period_mismatches",
    "attribute_mismatches",
    "exception_count"
]:

    assert transaction_recon_metrics[metric] == 0, \
        f"Transaction reconciliation failed: {metric}"

assert transaction_recon_metrics[
    "net_premium_variance"
] == Decimal("0.00")

assert transaction_recon_metrics[
    "absolute_premium_variance"
] == Decimal("0.00")

print("PASS | Transaction-level financial reconciliation")


# ------------------------------------------------
# S. Validate aggregation reconciliation
# ------------------------------------------------

assert aggregation_recon_metrics[
    "matched_groups"
] == persisted_gold_agg_metrics[
    "aggregation_records"
]

for metric in [

    "missing_groups",
    "unexpected_groups",
    "measure_mismatches",
    "transaction_variance",
    "exception_count"
]:

    assert aggregation_recon_metrics[metric] == 0, \
        f"Aggregation reconciliation failed: {metric}"

assert aggregation_recon_metrics[
    "net_gwp_variance"
] == Decimal("0.00")

assert aggregation_recon_metrics[
    "absolute_gwp_variance"
] == Decimal("0.00")

print("PASS | Aggregation-level financial reconciliation")


# ------------------------------------------------
# T. Display final reconciliation status
# ------------------------------------------------

print("==========================================")
print("SILVER-TO-GOLD FINANCIAL RECONCILIATION: PASS")
print("==========================================")

print("All financial transactions reconciled")
print("All financial aggregation groups reconciled")
print("No unexplained financial discrepancies")
print("Ready for final Gold validation")

print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 7. Validate Persisted Gold Financial Data
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC Perform final end-to-end financial validation
# MAGIC of the persistent Gold financial data products
# MAGIC against the independent source financial baseline.
# MAGIC
# MAGIC ### Input Tables
# MAGIC
# MAGIC - insurance_genie.audit.source_premium_snapshot
# MAGIC - insurance_genie.audit.source_financial_control
# MAGIC - insurance_genie.gold.fact_premium_transactions
# MAGIC - insurance_genie.gold.agg_monthly_gwp
# MAGIC
# MAGIC ### Processing Logic
# MAGIC
# MAGIC 1. Read persistent source and Gold tables.
# MAGIC 2. Validate Delta table format.
# MAGIC 3. Validate business transaction uniqueness.
# MAGIC 4. Compare financial record counts.
# MAGIC 5. Compare distinct policy counts.
# MAGIC 6. Compare independent source financial totals.
# MAGIC 7. Perform bidirectional source-to-Gold
# MAGIC    transaction comparison.
# MAGIC 8. Validate derived premium measures.
# MAGIC 9. Validate source file traceability.
# MAGIC 10. Display final financial readiness summary.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC
# MAGIC - Source transactions: 10,000
# MAGIC - Gold fact transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Gold aggregation records: 479
# MAGIC - Source files represented: 12
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Missing or changed source rows: 0
# MAGIC - Unexpected or changed Gold rows: 0
# MAGIC - Duplicate transaction keys: 0
# MAGIC - Financial variance: 0.00 USD
# MAGIC
# MAGIC ### Business Rules
# MAGIC
# MAGIC GWP is the signed sum of financial premium
# MAGIC transactions, including new business, renewals,
# MAGIC endorsements and cancellations.
# MAGIC
# MAGIC Financial comparisons must preserve decimal
# MAGIC precision.
# MAGIC
# MAGIC Transaction-level comparisons must use equivalent
# MAGIC columns and business grain.
# MAGIC
# MAGIC Distinct policy counts are non-additive across
# MAGIC aggregation groups.
# MAGIC
# MAGIC ### Production Considerations
# MAGIC
# MAGIC Final validation must use persisted data rather
# MAGIC than relying exclusively on in-memory DataFrames.
# MAGIC
# MAGIC Independent source control totals establish
# MAGIC the financial reconciliation baseline.
# MAGIC
# MAGIC Bidirectional EXCEPT ALL comparisons detect
# MAGIC missing, unexpected, changed and duplicate rows.
# MAGIC
# MAGIC A successful clean-baseline validation does not
# MAGIC replace negative testing with financial defects.
# MAGIC
# MAGIC In production, failed financial controls should
# MAGIC prevent publication or certification of the
# MAGIC affected financial data product.
# MAGIC
# MAGIC Genie provides conversational financial analysis
# MAGIC but does not replace deterministic financial
# MAGIC controls.
# MAGIC
# MAGIC ### Completion Criteria
# MAGIC
# MAGIC All final Gold financial validation checks pass.
# MAGIC
# MAGIC The clean financial baseline is ready for
# MAGIC financial reconciliation reporting and subsequent
# MAGIC Genie configuration.

# COMMAND ----------

# 7. Validate Persisted Gold Financial Data

from decimal import Decimal
from pyspark.sql import functions as F

# ------------------------------------------------
# A. Define independent financial baseline
# ------------------------------------------------

SOURCE_TABLE = (
    "insurance_genie.audit.source_premium_snapshot"
)

CONTROL_TABLE = (
    "insurance_genie.audit.source_financial_control"
)

GOLD_FACT_TABLE = (
    "insurance_genie.gold.fact_premium_transactions"
)

GOLD_AGG_TABLE = (
    "insurance_genie.gold.agg_monthly_gwp"
)

EXPECTED_GWP = Decimal("92497348.23")

print("==========================================")
print("FINAL GOLD FINANCIAL VALIDATION")
print("==========================================")


# ------------------------------------------------
# B. Read persistent financial tables
# ------------------------------------------------

df_final_source = (

    spark.table(SOURCE_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

df_final_control = (

    spark.table(CONTROL_TABLE)

    .filter(
        (F.col("batch_id") == BATCH_ID) &
        (F.col("currency_code") == "USD")
    )
)

df_final_fact = (

    spark.table(GOLD_FACT_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

df_final_agg = (

    spark.table(GOLD_AGG_TABLE)

    .filter(F.col("batch_id") == BATCH_ID)
)

print("PASS | Persistent financial tables readable")


# ------------------------------------------------
# C. Validate independent financial control
# ------------------------------------------------

assert df_final_control.count() == 1, \
    "Expected one independent financial control row"

control_row = df_final_control.first()

assert control_row["total_records"] == 10000
assert control_row["unique_transactions"] == 10000
assert control_row["unique_policies"] == 4000
assert control_row["total_gwp"] == EXPECTED_GWP

print("PASS | Independent source financial control")


# ------------------------------------------------
# D. Validate persistent Delta table format
# ------------------------------------------------

for table_name in [

    GOLD_FACT_TABLE,
    GOLD_AGG_TABLE

]:

    detail = spark.sql(

        f"DESCRIBE DETAIL {table_name}"

    ).first()

    assert detail["format"].lower() == "delta", \
        f"Unexpected table format: {table_name}"

    print(f"PASS | Delta format: {table_name}")


# ------------------------------------------------
# E. Calculate independent source financial metrics
# ------------------------------------------------

def final_financial_metrics(dataframe):

    return (

        dataframe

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

        .asDict()
    )


source_final_metrics = final_financial_metrics(
    df_final_source
)

fact_final_metrics = final_financial_metrics(
    df_final_fact
)


# ------------------------------------------------
# F. Validate source and Gold financial metrics
# ------------------------------------------------

for metric in [

    "total_records",
    "unique_transactions",
    "unique_policies",
    "total_gwp"

]:

    assert source_final_metrics[metric] == (
        control_row[metric]
    ), f"Source control mismatch: {metric}"

    assert fact_final_metrics[metric] == (
        control_row[metric]
    ), f"Gold fact control mismatch: {metric}"

    print(
        f"PASS | {metric}: "
        f"{fact_final_metrics[metric]}"
    )


# ------------------------------------------------
# G. Validate financial precision and currency
# ------------------------------------------------

assert (

    df_final_fact.schema["premium_amount"]
    .dataType.simpleString()

) == "decimal(18,2)"

for dataframe in [

    df_final_source,
    df_final_fact,
    df_final_agg

]:

    invalid_currency = (

        dataframe

        .filter(

            F.col("currency_code").isNull() |

            (F.col("currency_code") != "USD")
        )

        .count()
    )

    assert invalid_currency == 0

print("PASS | Financial decimal precision")
print("PASS | Financial currency")


# ------------------------------------------------
# H. Validate business key uniqueness
# ------------------------------------------------

def count_duplicate_keys(dataframe, keys):

    return (

        dataframe

        .groupBy(*keys)

        .count()

        .filter(F.col("count") > 1)

        .count()
    )


fact_duplicate_keys = count_duplicate_keys(

    df_final_fact,

    TRANSACTION_KEYS
)

agg_duplicate_keys = count_duplicate_keys(

    df_final_agg,

    aggregation_dimensions
)

assert fact_duplicate_keys == 0
assert agg_duplicate_keys == 0

print("PASS | Gold fact business key uniqueness")
print("PASS | Gold aggregation key uniqueness")


# ------------------------------------------------
# I. Define source financial comparison columns
# ------------------------------------------------

source_comparison_columns = [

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

for column in source_comparison_columns:

    assert column in df_final_source.columns
    assert column in df_final_fact.columns

    assert (

        df_final_source.schema[column].dataType

        ==

        df_final_fact.schema[column].dataType

    ), f"Comparison data type mismatch: {column}"


df_source_final_comparison = (

    df_final_source

    .select(*source_comparison_columns)
)

df_fact_final_comparison = (

    df_final_fact

    .select(*source_comparison_columns)
)


# ------------------------------------------------
# J. Perform bidirectional source-to-Gold comparison
# ------------------------------------------------

df_source_minus_gold = (

    df_source_final_comparison

    .exceptAll(df_fact_final_comparison)
)

df_gold_minus_source = (

    df_fact_final_comparison

    .exceptAll(df_source_final_comparison)
)

source_minus_gold_count = (
    df_source_minus_gold.count()
)

gold_minus_source_count = (
    df_gold_minus_source.count()
)

if source_minus_gold_count > 0:

    display(df_source_minus_gold)

if gold_minus_source_count > 0:

    display(df_gold_minus_source)

assert source_minus_gold_count == 0, \
    "Missing or changed source transactions"

assert gold_minus_source_count == 0, \
    "Unexpected or changed Gold transactions"

print("PASS | Source minus Gold comparison")
print("PASS | Gold minus Source comparison")


# ------------------------------------------------
# K. Validate Gold aggregation financial totals
# ------------------------------------------------

final_agg_metrics = (

    df_final_agg

    .agg(

        F.count("*")
        .alias("aggregation_records"),

        F.sum("transaction_count")
        .alias("total_transactions"),

        F.sum("total_gwp")
        .alias("total_gwp"),

        F.sum("new_business_premium")
        .alias("new_business_premium"),

        F.sum("renewal_premium")
        .alias("renewal_premium"),

        F.sum("endorsement_premium")
        .alias("endorsement_premium"),

        F.sum("cancellation_premium")
        .alias("cancellation_premium")
    )

    .first()

    .asDict()
)

assert final_agg_metrics[
    "aggregation_records"
] == 479

assert final_agg_metrics[
    "total_transactions"
] == control_row["unique_transactions"]

assert final_agg_metrics[
    "total_gwp"
] == control_row["total_gwp"]

print("PASS | Gold aggregation record count")
print("PASS | Aggregated transaction count")
print("PASS | Aggregated GWP")


# ------------------------------------------------
# L. Independently validate derived premium measures
# ------------------------------------------------

premium_measure_mapping = {

    "NEW_BUSINESS": "new_business_premium",

    "RENEWAL": "renewal_premium",

    "ENDORSEMENT": "endorsement_premium",

    "CANCELLATION": "cancellation_premium"
}

source_premium_by_type = {

    row["transaction_type"]: row["total_gwp"]

    for row in (

        df_final_source

        .groupBy("transaction_type")

        .agg(

            F.sum("premium_amount")
            .alias("total_gwp")
        )

        .collect()
    )
}

for transaction_type, measure in (
    premium_measure_mapping.items()
):

    expected_amount = source_premium_by_type.get(

        transaction_type,

        Decimal("0.00")
    )

    actual_amount = final_agg_metrics[measure]

    assert actual_amount == expected_amount, \
        f"Derived financial measure mismatch: {measure}"

    print(f"PASS | {measure}: {actual_amount}")


derived_premium_total = sum(

    [

        final_agg_metrics[measure]

        for measure in premium_measure_mapping.values()
    ],

    Decimal("0.00")
)

assert derived_premium_total == EXPECTED_GWP

print("PASS | Derived premium measure reconciliation")


# ------------------------------------------------
# M. Validate source file traceability
# ------------------------------------------------

distinct_source_files = (

    df_final_fact

    .select("source_file_path")

    .distinct()

    .count()
)

invalid_file_metadata = (

    df_final_fact

    .filter(

        F.col("source_file_path").isNull() |

        (F.trim(F.col("source_file_path")) == "")
    )

    .count()
)

assert distinct_source_files == 12
assert invalid_file_metadata == 0

print("PASS | Source file traceability")
print("PASS | Source file metadata completeness")


# ------------------------------------------------
# N. Calculate final financial variances
# ------------------------------------------------

source_gwp = source_final_metrics["total_gwp"]

fact_gwp = fact_final_metrics["total_gwp"]

aggregation_gwp = final_agg_metrics["total_gwp"]

source_to_fact_variance = (
    fact_gwp - source_gwp
)

source_to_agg_variance = (
    aggregation_gwp - source_gwp
)

fact_to_agg_variance = (
    aggregation_gwp - fact_gwp
)

assert source_to_fact_variance == Decimal("0.00")
assert source_to_agg_variance == Decimal("0.00")
assert fact_to_agg_variance == Decimal("0.00")

print("PASS | Source-to-Gold fact financial variance")
print("PASS | Source-to-Gold aggregation variance")
print("PASS | Fact-to-aggregation financial variance")


# ------------------------------------------------
# O. Display final financial control summary
# ------------------------------------------------

print("==========================================")
print("FINAL GOLD FINANCIAL VALIDATION SUMMARY")
print("==========================================")

print(f"Batch ID             : {BATCH_ID}")

print("------------------------------------------")

print(
    "Source transactions  :",
    source_final_metrics["total_records"]
)

print(
    "Gold fact records    :",
    fact_final_metrics["total_records"]
)

print(
    "Unique transactions  :",
    fact_final_metrics["unique_transactions"]
)

print(
    "Unique policies      :",
    fact_final_metrics["unique_policies"]
)

print(
    "Aggregation records  :",
    final_agg_metrics["aggregation_records"]
)

print(
    "Aggregated txn count :",
    final_agg_metrics["total_transactions"]
)

print(
    "Source files         :",
    distinct_source_files
)

print("------------------------------------------")

print(f"Source GWP           : {source_gwp}")
print(f"Gold fact GWP        : {fact_gwp}")
print(f"Gold aggregation GWP : {aggregation_gwp}")

print("------------------------------------------")

print(
    "Source minus Gold    :",
    source_minus_gold_count
)

print(
    "Gold minus Source    :",
    gold_minus_source_count
)

print(
    "Duplicate fact keys  :",
    fact_duplicate_keys
)

print(
    "Duplicate agg keys   :",
    agg_duplicate_keys
)

print("------------------------------------------")

print(
    "Source-to-fact variance :",
    source_to_fact_variance
)

print(
    "Source-to-agg variance  :",
    source_to_agg_variance
)

print(
    "Fact-to-agg variance    :",
    fact_to_agg_variance
)

print("==========================================")
print("FINAL GOLD FINANCIAL VALIDATION: PASS")
print("==========================================")

print("Independent source financial controls reconciled")
print("Gold financial data products validated")
print("Clean financial baseline established")
print("GOLD FINANCIAL PROCESSING NOTEBOOK COMPLETED")

print("==========================================")

# COMMAND ----------

