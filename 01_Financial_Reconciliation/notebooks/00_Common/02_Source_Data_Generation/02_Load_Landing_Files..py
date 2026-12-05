# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC # 02 - Load Landing Files
# MAGIC
# MAGIC ## Business Purpose
# MAGIC Simulate the delivery of financial source extracts
# MAGIC from Guidewire and Legacy Policy Administration
# MAGIC Systems into the enterprise Lakehouse Landing layer.
# MAGIC
# MAGIC ## Notebook Responsibilities
# MAGIC - Read persisted source financial transactions.
# MAGIC - Validate the original source financial baseline.
# MAGIC - Create a governed Landing schema and Volume.
# MAGIC - Write source-specific Parquet files.
# MAGIC - Validate physical file creation.
# MAGIC - Perform Source-to-Landing financial reconciliation.
# MAGIC
# MAGIC ## Source Tables
# MAGIC insurance_genie.audit.source_premium_snapshot
# MAGIC
# MAGIC insurance_genie.audit.source_financial_control
# MAGIC
# MAGIC ## Target Landing Volume
# MAGIC insurance_genie.landing.premium_files
# MAGIC
# MAGIC ## Expected Financial Baseline
# MAGIC - Total records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC
# MAGIC ## Execution Design
# MAGIC This notebook is independently executable.
# MAGIC
# MAGIC It consumes persistent Delta tables created by
# MAGIC the source generation notebook.
# MAGIC
# MAGIC No source regeneration or %run dependency
# MAGIC is required.
# MAGIC
# MAGIC ## Data Classification
# MAGIC Synthetic financial data for development and testing.

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 1. Initialize Landing Configuration
# MAGIC
# MAGIC ### Purpose
# MAGIC Initialize the configuration parameters required
# MAGIC for financial source extraction and Landing
# MAGIC file creation.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC Define the following configuration parameters:
# MAGIC
# MAGIC - Unity Catalog name
# MAGIC - Source financial transaction table
# MAGIC - Source financial control table
# MAGIC - Landing schema and Volume
# MAGIC - Landing storage path
# MAGIC - Source system identifiers
# MAGIC - Financial batch identifier
# MAGIC - Expected financial control totals
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC All configuration parameters are initialized
# MAGIC and available within the current notebook.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Configuration parameters should be independent
# MAGIC of notebook processing logic.
# MAGIC
# MAGIC Production workflows may supply these parameters
# MAGIC through Lakeflow Jobs, environment-specific
# MAGIC configuration files or metadata tables.
# MAGIC
# MAGIC This approach supports deployment across
# MAGIC development, testing and production environments.

# COMMAND ----------

# 1. Initialize Landing Configuration

from pyspark.sql import functions as F
from decimal import Decimal
from datetime import date

# Unity Catalog configuration
CATALOG = "insurance_genie"

# Persisted source tables
SOURCE_TABLE = (
    f"{CATALOG}.audit.source_premium_snapshot"
)

CONTROL_TABLE = (
    f"{CATALOG}.audit.source_financial_control"
)

# Landing configuration
LANDING_SCHEMA = "landing"
LANDING_VOLUME = "premium_files"

LANDING_PATH = (
    f"/Volumes/{CATALOG}/"
    f"{LANDING_SCHEMA}/{LANDING_VOLUME}"
)

# Source system configuration
SOURCE_SYSTEMS = [
    "GUIDEWIRE",
    "LEGACY_PAS"
]

# Batch configuration
BATCH_ID = "FIN_BATCH_20260630_001"
CURRENCY_CODE = "USD"

# Expected financial baseline
EXPECTED_RECORDS = 10000
EXPECTED_TRANSACTIONS = 10000
EXPECTED_POLICIES = 4000
EXPECTED_GWP = Decimal("92497348.23")

# Display configuration
print("==========================================")
print("LANDING CONFIGURATION")
print("==========================================")

print(f"Catalog          : {CATALOG}")
print(f"Source table     : {SOURCE_TABLE}")
print(f"Control table    : {CONTROL_TABLE}")
print(f"Landing schema   : {LANDING_SCHEMA}")
print(f"Landing volume   : {LANDING_VOLUME}")
print(f"Landing path     : {LANDING_PATH}")
print(f"Source systems   : {SOURCE_SYSTEMS}")
print(f"Batch ID         : {BATCH_ID}")
print(f"Currency         : {CURRENCY_CODE}")
print(f"Expected records : {EXPECTED_RECORDS}")
print(f"Expected GWP     : {EXPECTED_GWP}")

print("==========================================")
print("Configuration initialized successfully")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 2. Validate Persisted Source Data
# MAGIC
# MAGIC ### Purpose
# MAGIC Validate the persisted source financial transactions
# MAGIC and financial control totals before Landing ingestion.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Read the persisted source transaction table.
# MAGIC - Filter transactions by batch and currency.
# MAGIC - Read the corresponding financial control record.
# MAGIC - Calculate actual source financial totals.
# MAGIC - Compare actual totals with persisted controls
# MAGIC   and the original verified financial baseline.
# MAGIC - Validate the expected source systems.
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
# MAGIC - Source systems: GUIDEWIRE and LEGACY_PAS
# MAGIC - Validation status: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Every processing notebook should validate its
# MAGIC input dependencies before processing begins.
# MAGIC
# MAGIC Input validation protects downstream processing
# MAGIC against missing batches, unexpected financial
# MAGIC changes and incomplete source extracts.
# MAGIC
# MAGIC This notebook reads persistent Delta tables
# MAGIC without executing the source generation notebook.

# COMMAND ----------

# 2. Validate Persisted Source Data

# Read persisted source transactions
df_source = (
    spark.table(SOURCE_TABLE)
    .filter(
        (F.col("batch_id") == BATCH_ID) &
        (F.col("currency_code") == CURRENCY_CODE)
    )
)

# Read persisted financial controls
df_control = (
    spark.table(CONTROL_TABLE)
    .filter(
        (F.col("batch_id") == BATCH_ID) &
        (F.col("currency_code") == CURRENCY_CODE) &
        (F.col("data_stage") == "SOURCE")
    )
)

assert df_control.count() == 1, \
    "Missing or duplicate source financial controls"

control = df_control.first()

# Calculate actual source financial totals
actual = df_source.agg(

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
    ).alias("total_gwp")

).first()

# Define expected financial controls
expected = {
    "total_records": EXPECTED_RECORDS,
    "unique_transactions": EXPECTED_TRANSACTIONS,
    "unique_policies": EXPECTED_POLICIES,
    "total_gwp": EXPECTED_GWP
}

# Validate actual and persisted financial totals
for metric, expected_value in expected.items():

    assert actual[metric] == expected_value, \
        f"Source data mismatch: {metric}"

    assert control[metric] == expected_value, \
        f"Financial control mismatch: {metric}"

    print(f"PASS | {metric}: {expected_value}")

# Validate source systems
actual_sources = {
    row["source_system"]
    for row in df_source
        .select("source_system")
        .distinct()
        .collect()
}

assert actual_sources == set(SOURCE_SYSTEMS), \
    "Unexpected source systems"

print(f"PASS | Source systems: {sorted(actual_sources)}")

print("==========================================")
print("PERSISTED SOURCE DATA VALIDATION: PASS")
print("Source data is ready for Landing ingestion")
print("==========================================")

# Display source-specific financial totals
display(
    df_source
    .groupBy("source_system")
    .agg(
        F.count("*").alias("total_records"),
        F.sum("premium_amount").alias("total_gwp")
    )
    .orderBy("source_system")
)

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 3. Create Landing Schema and Managed Volume
# MAGIC
# MAGIC ### Purpose
# MAGIC Establish a governed file-based Landing layer
# MAGIC for incoming financial source extracts.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Create a dedicated Landing schema.
# MAGIC - Create a Unity Catalog managed Volume.
# MAGIC - Register descriptive metadata for both objects.
# MAGIC - Establish a governed file storage location
# MAGIC   for incoming financial source data.
# MAGIC
# MAGIC ### Unity Catalog Objects
# MAGIC Catalog: insurance_genie
# MAGIC
# MAGIC Schema: landing
# MAGIC
# MAGIC Volume: premium_files
# MAGIC
# MAGIC ### Landing Storage Path
# MAGIC /Volumes/insurance_genie/landing/premium_files
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC A managed Landing Volume is successfully created
# MAGIC and available for storing financial source files.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Unity Catalog Volumes provide governed access
# MAGIC to non-tabular files such as Parquet, CSV,
# MAGIC JSON and other source documents.
# MAGIC
# MAGIC Production Azure Databricks implementations
# MAGIC may use external Volumes backed by ADLS Gen2.
# MAGIC
# MAGIC This project uses a managed Volume within
# MAGIC Databricks Free Edition without provisioning
# MAGIC additional Azure infrastructure.
# MAGIC
# MAGIC IF NOT EXISTS supports repeatable infrastructure
# MAGIC initialization without recreating existing objects.

# COMMAND ----------

# 3. Create Landing Schema and Managed Volume

# Create Landing schema
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS
    {CATALOG}.{LANDING_SCHEMA}
    COMMENT 'Landing layer for incoming financial source files'
""")

print(
    f"Landing schema available: "
    f"{CATALOG}.{LANDING_SCHEMA}"
)

# Create managed Landing Volume
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS
    {CATALOG}.{LANDING_SCHEMA}.{LANDING_VOLUME}
    COMMENT 'Managed volume for incoming premium transaction files'
""")

print(
    f"Landing Volume available: "
    f"{CATALOG}.{LANDING_SCHEMA}.{LANDING_VOLUME}"
)

print(f"Landing storage path: {LANDING_PATH}")

print("==========================================")
print("LANDING INFRASTRUCTURE INITIALIZED")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 4. Validate Managed Landing Volume
# MAGIC
# MAGIC ### Purpose
# MAGIC Independently verify that the Landing Volume
# MAGIC has been successfully registered in Unity Catalog
# MAGIC and is accessible for file-based ingestion.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - List available Volumes in the Landing schema.
# MAGIC - Verify the expected Volume exists.
# MAGIC - Verify the Volume type is MANAGED.
# MAGIC - Retrieve detailed Volume metadata.
# MAGIC - Validate physical storage accessibility.
# MAGIC - Stop processing if validation fails.
# MAGIC
# MAGIC ### Target Volume
# MAGIC insurance_genie.landing.premium_files
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Volume registration: PASS
# MAGIC - Volume type: MANAGED
# MAGIC - Storage accessibility: PASS
# MAGIC - Validation status: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Successful infrastructure creation does not
# MAGIC automatically guarantee storage accessibility.
# MAGIC
# MAGIC Infrastructure validation should confirm object
# MAGIC registration, configuration, permissions and
# MAGIC storage accessibility before ingestion begins.
# MAGIC
# MAGIC An empty Volume is expected before the first
# MAGIC financial source extract is delivered.

# COMMAND ----------

# 4. Validate Managed Landing Volume

# Define fully qualified Volume name
VOLUME_NAME = (
    f"{CATALOG}.{LANDING_SCHEMA}.{LANDING_VOLUME}"
)

# List registered Volumes
df_volumes = spark.sql(f"""
    SHOW VOLUMES IN {CATALOG}.{LANDING_SCHEMA}
""")

display(df_volumes)

# Retrieve Volume metadata
df_volume_details = spark.sql(f"""
    DESCRIBE VOLUME {VOLUME_NAME}
""")

display(df_volume_details)

# Validate Volume registration and type
volume_details = df_volume_details.first()

assert volume_details is not None, \
    "Landing Volume metadata not found"

assert volume_details["name"] == LANDING_VOLUME, \
    "Unexpected Volume name"

assert volume_details["volume_type"].upper() == "MANAGED", \
    "Unexpected Volume type"

print("PASS | Volume registration")
print("PASS | Volume type: MANAGED")

# Validate physical storage accessibility
landing_files = dbutils.fs.ls(LANDING_PATH)

print("PASS | Storage accessibility")
print(f"Existing file/directory count: {len(landing_files)}")

print("==========================================")
print("MANAGED LANDING VOLUME VALIDATION: PASS")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 5. Write Source Financial Transactions to Landing
# MAGIC
# MAGIC ### Purpose
# MAGIC Simulate the delivery of financial source extracts
# MAGIC from Guidewire and Legacy Policy Administration
# MAGIC Systems into the Lakehouse Landing layer.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Read the validated source financial transactions.
# MAGIC - Separate transactions by source system.
# MAGIC - Organize files by source system and batch ID.
# MAGIC - Write financial transactions in Parquet format.
# MAGIC - Preserve original financial values and data types.
# MAGIC - Prevent accidental replacement of existing files.
# MAGIC
# MAGIC ### Source Table
# MAGIC insurance_genie.audit.source_premium_snapshot
# MAGIC
# MAGIC ### Target Landing Volume
# MAGIC /Volumes/insurance_genie/landing/premium_files
# MAGIC
# MAGIC ### File Organization
# MAGIC Source System / Batch ID / Parquet Files
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC GUIDEWIRE:
# MAGIC - Records: 7,600
# MAGIC - GWP: 69,610,373.50 USD
# MAGIC
# MAGIC LEGACY_PAS:
# MAGIC - Records: 2,400
# MAGIC - GWP: 22,886,974.73 USD
# MAGIC
# MAGIC Total:
# MAGIC - Records: 10,000
# MAGIC - GWP: 92,497,348.23 USD
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Landing files should be immutable and organized
# MAGIC by source system, extraction date and batch ID.
# MAGIC
# MAGIC Original source files should be retained to support
# MAGIC replay, auditability and financial investigations.
# MAGIC
# MAGIC Production ingestion should also use batch manifests,
# MAGIC completion markers and file-level validation.
# MAGIC
# MAGIC Existing batch files must not be silently overwritten.

# COMMAND ----------

# 5. Write Source Financial Transactions to Landing

for source in SOURCE_SYSTEMS:

    # Construct source-specific batch path
    source_path = (
        f"{LANDING_PATH}/{source}/{BATCH_ID}"
    )

    # Filter validated source transactions
    df_source_extract = (
        df_source
        .filter(F.col("source_system") == source)
    )

    # Calculate source-specific financial totals
    source_metrics = (
        df_source_extract
        .agg(
            F.count("*").alias("total_records"),
            F.sum("premium_amount").alias("total_gwp")
        )
        .first()
    )

    # Write source financial transactions as Parquet
    (
        df_source_extract.write
        .format("parquet")
        .mode("error")
        .save(source_path)
    )

    print("==========================================")
    print(f"Source system : {source}")
    print(f"Batch ID      : {BATCH_ID}")
    print(f"Records       : {source_metrics['total_records']}")
    print(f"Total GWP     : {source_metrics['total_gwp']}")
    print(f"Landing path  : {source_path}")
    print("Write status  : SUCCESS")

print("==========================================")
print("LANDING FILE CREATION COMPLETED")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 6. Validate Physical Landing Files
# MAGIC
# MAGIC ### Purpose
# MAGIC Verify that financial source files have been
# MAGIC successfully written to the managed Landing Volume.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Access each source-specific batch directory.
# MAGIC - List available physical files.
# MAGIC - Identify Parquet data files.
# MAGIC - Validate that Parquet files exist.
# MAGIC - Validate that file sizes are greater than zero.
# MAGIC - Calculate total file count and storage size.
# MAGIC - Stop processing if validation fails.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC Valid Parquet files are available for both
# MAGIC GUIDEWIRE and LEGACY_PAS source systems.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Physical file validation is an important
# MAGIC pre-ingestion control.
# MAGIC
# MAGIC Production implementations should validate:
# MAGIC - Expected file names and formats
# MAGIC - File counts against source manifests
# MAGIC - File sizes and checksums
# MAGIC - Batch completion indicators
# MAGIC - Missing or incomplete source deliveries
# MAGIC
# MAGIC Physical file validation does not guarantee
# MAGIC financial accuracy or record completeness.
# MAGIC
# MAGIC Financial reconciliation must be performed
# MAGIC independently after reading the Landing files.

# COMMAND ----------

# 6. Validate Physical Landing Files

file_inventory = []

for source in SOURCE_SYSTEMS:

    # Construct source-specific batch path
    source_path = (
        f"{LANDING_PATH}/{source}/{BATCH_ID}"
    )

    # List physical files
    files = dbutils.fs.ls(source_path)

    # Identify Parquet data files
    parquet_files = [
        file for file in files
        if file.name.endswith(".parquet")
    ]

    # Validate file availability
    assert len(parquet_files) > 0, \
        f"No Parquet files found for {source}"

    # Validate file sizes
    assert all(
        file.size > 0 for file in parquet_files
    ), f"Empty Parquet file found for {source}"

    # Calculate total storage size
    total_bytes = sum(
        file.size for file in parquet_files
    )

    print("==========================================")
    print(f"Source system : {source}")
    print(f"Batch ID      : {BATCH_ID}")
    print(f"Parquet files : {len(parquet_files)}")
    print(f"Total bytes   : {total_bytes}")
    print(f"Total KB      : {total_bytes / 1024:.2f}")
    print("File validation: PASS")

    # Capture physical file inventory
    for file in parquet_files:

        file_inventory.append((
            source,
            BATCH_ID,
            file.name,
            file.path,
            file.size
        ))

# Create file inventory DataFrame
df_file_inventory = spark.createDataFrame(
    file_inventory,
    [
        "source_system",
        "batch_id",
        "file_name",
        "file_path",
        "file_size_bytes"
    ]
)

display(
    df_file_inventory.orderBy(
        "source_system",
        "file_name"
    )
)

print("==========================================")
print("PHYSICAL LANDING FILE VALIDATION: PASS")
print(f"Total Parquet files: {len(file_inventory)}")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 7. Perform Source-to-Landing Financial Reconciliation
# MAGIC
# MAGIC ### Purpose
# MAGIC Verify that the original source financial transactions
# MAGIC have been transferred into Landing without record
# MAGIC loss, duplicate transactions or financial discrepancies.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Read the actual Landing Parquet files.
# MAGIC - Calculate source-specific Landing financial totals.
# MAGIC - Calculate original source financial totals.
# MAGIC - Compare source and Landing using a full outer join.
# MAGIC - Calculate record count variance.
# MAGIC - Calculate unique transaction count variance.
# MAGIC - Calculate financial amount variance.
# MAGIC - Validate overall Landing totals against the
# MAGIC   persisted source financial control table.
# MAGIC - Stop processing if reconciliation fails.
# MAGIC
# MAGIC ### Reconciliation Rules
# MAGIC Record Variance = Source Records - Landing Records
# MAGIC
# MAGIC Transaction Variance =
# MAGIC Source Unique Transactions - Landing Unique Transactions
# MAGIC
# MAGIC Financial Variance = Source GWP - Landing GWP
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC GUIDEWIRE:
# MAGIC - Records: 7,600
# MAGIC - GWP: 69,610,373.50 USD
# MAGIC - Financial variance: 0.00
# MAGIC
# MAGIC LEGACY_PAS:
# MAGIC - Records: 2,400
# MAGIC - GWP: 22,886,974.73 USD
# MAGIC - Financial variance: 0.00
# MAGIC
# MAGIC Overall:
# MAGIC - Records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - GWP: 92,497,348.23 USD
# MAGIC - Reconciliation status: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Financial reconciliation must be performed
# MAGIC independently of the original file write operation.
# MAGIC
# MAGIC Matching aggregate totals do not guarantee
# MAGIC transaction-level accuracy because individual
# MAGIC financial discrepancies may offset each other.
# MAGIC
# MAGIC Detailed transaction-level reconciliation will
# MAGIC be implemented in the Financial Reconciliation Engine.
# MAGIC
# MAGIC The validated Landing files will become the
# MAGIC persistent input for the Bronze ingestion notebook.

# COMMAND ----------

# 7. Perform Source-to-Landing Financial Reconciliation

# Read actual Landing Parquet files
landing_paths = [
    f"{LANDING_PATH}/{source}/{BATCH_ID}"
    for source in SOURCE_SYSTEMS
]

df_landing = spark.read.parquet(*landing_paths)

# Calculate original source financial totals
df_source_totals = (
    df_source
    .groupBy(
        "source_system",
        "batch_id",
        "currency_code"
    )
    .agg(
        F.count("*").alias("source_records"),

        F.countDistinct(
            "transaction_id"
        ).alias("source_transactions"),

        F.sum(
            "premium_amount"
        ).alias("source_gwp")
    )
)

# Calculate actual Landing financial totals
df_landing_totals = (
    df_landing
    .groupBy(
        "source_system",
        "batch_id",
        "currency_code"
    )
    .agg(
        F.count("*").alias("landing_records"),

        F.countDistinct(
            "transaction_id"
        ).alias("landing_transactions"),

        F.sum(
            "premium_amount"
        ).alias("landing_gwp")
    )
)

# Compare source and Landing financial totals
df_reconciliation = (
    df_source_totals

    .join(
        df_landing_totals,
        [
            "source_system",
            "batch_id",
            "currency_code"
        ],
        "full_outer"
    )

    .withColumn(
        "record_variance",
        F.col("source_records") -
        F.col("landing_records")
    )

    .withColumn(
        "transaction_variance",
        F.col("source_transactions") -
        F.col("landing_transactions")
    )

    .withColumn(
        "financial_variance",
        F.col("source_gwp") -
        F.col("landing_gwp")
    )

    .withColumn(
        "reconciliation_status",
        F.when(
            (F.col("record_variance") == 0) &
            (F.col("transaction_variance") == 0) &
            (F.col("financial_variance") == 0),
            "PASS"
        ).otherwise("FAIL")
    )
)

# Display source-specific reconciliation results
display(
    df_reconciliation.select(
        "source_system",
        "source_records",
        "landing_records",
        "record_variance",
        "source_transactions",
        "landing_transactions",
        "transaction_variance",
        "source_gwp",
        "landing_gwp",
        "financial_variance",
        "reconciliation_status"
    ).orderBy("source_system")
)

# Validate source-specific reconciliation
failed_count = (
    df_reconciliation
    .filter(
        F.col("reconciliation_status") == "FAIL"
    )
    .count()
)

assert failed_count == 0, \
    "Source-to-Landing reconciliation failed"

# Calculate overall Landing financial totals
landing_result = df_landing.agg(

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
    ).alias("total_gwp")

).first()

# Compare against persisted financial controls
for metric in [
    "total_records",
    "unique_transactions",
    "unique_policies",
    "total_gwp"
]:

    assert landing_result[metric] == control[metric], \
        f"Landing financial mismatch: {metric}"

    print(f"PASS | {metric}: {landing_result[metric]}")

print("==========================================")
print("SOURCE-TO-LANDING RECONCILIATION: PASS")
print("Both source systems reconciled successfully")
print("Landing files are ready for Bronze ingestion")
print("==========================================")

# COMMAND ----------

