# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC # 01 - Ingest Premium Transactions
# MAGIC
# MAGIC ## Business Purpose
# MAGIC Ingest financial source extracts from the Landing
# MAGIC layer into a governed Bronze Delta table using
# MAGIC Databricks Auto Loader.
# MAGIC
# MAGIC ## Notebook Responsibilities
# MAGIC - Validate persistent Landing files.
# MAGIC - Configure Auto Loader for incremental ingestion.
# MAGIC - Configure schema and checkpoint storage.
# MAGIC - Capture file-level ingestion metadata.
# MAGIC - Persist original financial transactions in Bronze.
# MAGIC - Perform Landing-to-Bronze financial reconciliation.
# MAGIC - Validate restart and duplicate prevention behavior.
# MAGIC
# MAGIC ## Source Landing Volume
# MAGIC insurance_genie.landing.premium_files
# MAGIC
# MAGIC ## Target Bronze Table
# MAGIC insurance_genie.bronze.premium_transactions
# MAGIC
# MAGIC ## Ingestion State Volume
# MAGIC insurance_genie.bronze.ingestion_state
# MAGIC
# MAGIC ## Expected Financial Baseline
# MAGIC - Source systems: GUIDEWIRE and LEGACY_PAS
# MAGIC - Landing Parquet files: 12
# MAGIC - Total records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC
# MAGIC ## Execution Design
# MAGIC This notebook is independently executable.
# MAGIC
# MAGIC It consumes persistent Landing files without
# MAGIC rerunning previous notebooks.
# MAGIC
# MAGIC Auto Loader uses persistent checkpoints to track
# MAGIC incrementally processed source files.
# MAGIC
# MAGIC ## Data Classification
# MAGIC Synthetic financial data for development and testing.

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 1. Initialize Bronze Configuration
# MAGIC
# MAGIC ### Purpose
# MAGIC Initialize configuration parameters required
# MAGIC for incremental Bronze financial ingestion.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC Define the following configuration parameters:
# MAGIC
# MAGIC - Unity Catalog name
# MAGIC - Landing Volume and storage path
# MAGIC - Bronze target Delta table
# MAGIC - Bronze ingestion state Volume
# MAGIC - Auto Loader schema storage location
# MAGIC - Structured Streaming checkpoint location
# MAGIC - Source system identifiers
# MAGIC - Batch identifier and currency
# MAGIC - Expected financial control totals
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC All Bronze ingestion configuration parameters
# MAGIC are initialized and available within the notebook.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Auto Loader schema and checkpoint locations
# MAGIC must be persistent across notebook executions.
# MAGIC
# MAGIC Checkpoint locations must not be shared by
# MAGIC independent streaming queries.
# MAGIC
# MAGIC Ingestion state must be stored separately
# MAGIC from incoming source data files.
# MAGIC
# MAGIC Production configuration should be parameterized
# MAGIC through Lakeflow Jobs or environment-specific
# MAGIC configuration management.

# COMMAND ----------

# 1. Initialize Bronze Configuration

from pyspark.sql import functions as F
from decimal import Decimal
from datetime import date

# Unity Catalog configuration
CATALOG = "insurance_genie"

# Landing configuration
LANDING_SCHEMA = "landing"
LANDING_VOLUME = "premium_files"

LANDING_PATH = (
    f"/Volumes/{CATALOG}/"
    f"{LANDING_SCHEMA}/{LANDING_VOLUME}"
)

# Bronze configuration
BRONZE_SCHEMA = "bronze"

BRONZE_TABLE = (
    f"{CATALOG}.{BRONZE_SCHEMA}.premium_transactions"
)

# Persisted financial control table
CONTROL_TABLE = (
    f"{CATALOG}.audit.source_financial_control"
)

# Ingestion state configuration
STATE_VOLUME = "ingestion_state"

STATE_PATH = (
    f"/Volumes/{CATALOG}/"
    f"{BRONZE_SCHEMA}/{STATE_VOLUME}"
)

# Auto Loader schema location
SCHEMA_LOCATION = (
    f"{STATE_PATH}/schemas/premium_transactions"
)

# Structured Streaming checkpoint location
CHECKPOINT_LOCATION = (
    f"{STATE_PATH}/checkpoints/premium_transactions"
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
EXPECTED_FILES = 12
EXPECTED_RECORDS = 10000
EXPECTED_TRANSACTIONS = 10000
EXPECTED_POLICIES = 4000
EXPECTED_GWP = Decimal("92497348.23")

# Display configuration
print("==========================================")
print("BRONZE INGESTION CONFIGURATION")
print("==========================================")

print(f"Catalog          : {CATALOG}")
print(f"Landing path     : {LANDING_PATH}")
print(f"Bronze table     : {BRONZE_TABLE}")
print(f"Control table    : {CONTROL_TABLE}")
print(f"State Volume     : {STATE_VOLUME}")
print(f"State path       : {STATE_PATH}")
print(f"Schema location  : {SCHEMA_LOCATION}")
print(f"Checkpoint       : {CHECKPOINT_LOCATION}")
print(f"Source systems   : {SOURCE_SYSTEMS}")
print(f"Batch ID         : {BATCH_ID}")
print(f"Currency         : {CURRENCY_CODE}")
print(f"Expected files   : {EXPECTED_FILES}")
print(f"Expected records : {EXPECTED_RECORDS}")
print(f"Expected GWP     : {EXPECTED_GWP}")

print("==========================================")
print("BRONZE CONFIGURATION INITIALIZED")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 2. Validate Landing Input
# MAGIC
# MAGIC ### Purpose
# MAGIC Validate the persistent Landing financial files
# MAGIC before initiating Bronze Auto Loader ingestion.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Identify source-specific batch directories.
# MAGIC - Validate physical Parquet file availability.
# MAGIC - Validate expected file counts and file sizes.
# MAGIC - Read Landing financial transactions.
# MAGIC - Validate batch identifiers and currency codes.
# MAGIC - Calculate actual Landing financial totals.
# MAGIC - Compare actual totals against persisted
# MAGIC   source financial controls.
# MAGIC - Stop processing if any validation fails.
# MAGIC
# MAGIC ### Source Landing Volume
# MAGIC /Volumes/insurance_genie/landing/premium_files
# MAGIC
# MAGIC ### Financial Control Table
# MAGIC insurance_genie.audit.source_financial_control
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - GUIDEWIRE files: 8
# MAGIC - LEGACY_PAS files: 4
# MAGIC - Total Parquet files: 12
# MAGIC - Total records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Validation status: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Every ingestion notebook must independently
# MAGIC validate its persistent input dependencies.
# MAGIC
# MAGIC Production file counts and financial control
# MAGIC totals should be obtained from source manifests
# MAGIC and persisted batch control records rather than
# MAGIC hardcoded configuration values.
# MAGIC
# MAGIC This validation establishes the clean financial
# MAGIC baseline before Bronze ingestion begins.

# COMMAND ----------

# 2. Validate Landing Input

landing_paths = []
total_file_count = 0

# Validate physical Landing files
for source in SOURCE_SYSTEMS:

    source_path = (
        f"{LANDING_PATH}/{source}/{BATCH_ID}"
    )

    files = dbutils.fs.ls(source_path)

    parquet_files = [
        file for file in files
        if file.name.endswith(".parquet")
    ]

    assert len(parquet_files) > 0, \
        f"No Landing files found for {source}"

    assert all(
        file.size > 0 for file in parquet_files
    ), f"Empty Landing file found for {source}"

    total_file_count += len(parquet_files)

    landing_paths.append(source_path)

    print(
        f"PASS | {source}: "
        f"{len(parquet_files)} Parquet files"
    )

# Validate overall file count
assert total_file_count == EXPECTED_FILES, \
    "Landing file count mismatch"

print(f"PASS | Total files: {total_file_count}")

# Read actual Landing financial transactions
df_landing = spark.read.parquet(*landing_paths)

# Validate batch, currency and source metadata
invalid_records = (
    df_landing
    .filter(
        F.col("batch_id").isNull() |
        F.col("currency_code").isNull() |
        F.col("source_system").isNull() |
        (F.col("batch_id") != BATCH_ID) |
        (F.col("currency_code") != CURRENCY_CODE) |
        (~F.col("source_system").isin(SOURCE_SYSTEMS))
    )
    .count()
)

assert invalid_records == 0, \
    "Invalid Landing batch or source metadata"

print("PASS | Batch, currency and source metadata")

# Read persisted source financial controls
df_control = (
    spark.table(CONTROL_TABLE)
    .filter(
        (F.col("batch_id") == BATCH_ID) &
        (F.col("currency_code") == CURRENCY_CODE) &
        (F.col("data_stage") == "SOURCE")
    )
)

assert df_control.count() == 1, \
    "Missing or duplicate financial controls"

control = df_control.first()

# Calculate actual Landing financial totals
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

# Original verified financial baseline
expected = {
    "total_records": EXPECTED_RECORDS,
    "unique_transactions": EXPECTED_TRANSACTIONS,
    "unique_policies": EXPECTED_POLICIES,
    "total_gwp": EXPECTED_GWP
}

# Compare actual Landing totals with source controls
for metric, expected_value in expected.items():

    assert control[metric] == expected_value, \
        f"Source control mismatch: {metric}"

    assert landing_result[metric] == control[metric], \
        f"Landing financial mismatch: {metric}"

    print(f"PASS | {metric}: {landing_result[metric]}")

# Display source-specific financial totals
display(
    df_landing
    .groupBy("source_system")
    .agg(
        F.count("*").alias("total_records"),
        F.sum("premium_amount").alias("total_gwp")
    )
    .orderBy("source_system")
)

print("==========================================")
print("BRONZE INPUT VALIDATION: PASS")
print("Landing files are ready for Auto Loader")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 3. Create Bronze Ingestion State Volume
# MAGIC
# MAGIC ### Purpose
# MAGIC Establish persistent and governed storage for
# MAGIC Auto Loader schema management and Structured
# MAGIC Streaming checkpoint information.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Create a Unity Catalog managed Volume.
# MAGIC - Verify Volume registration and type.
# MAGIC - Validate storage accessibility.
# MAGIC - Create separate schema and checkpoint directories.
# MAGIC
# MAGIC ### Target Volume
# MAGIC insurance_genie.bronze.ingestion_state
# MAGIC
# MAGIC ### Schema Location
# MAGIC /Volumes/insurance_genie/bronze/ingestion_state/schemas/premium_transactions
# MAGIC
# MAGIC ### Checkpoint Location
# MAGIC /Volumes/insurance_genie/bronze/ingestion_state/checkpoints/premium_transactions
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Managed Volume creation: PASS
# MAGIC - Volume registration: PASS
# MAGIC - Storage accessibility: PASS
# MAGIC - Schema directory initialization: PASS
# MAGIC - Checkpoint directory initialization: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Ingestion state must be stored separately from
# MAGIC incoming source files and target table data.
# MAGIC
# MAGIC Each independent streaming query must have
# MAGIC its own checkpoint location.
# MAGIC
# MAGIC Checkpoint information must be retained across
# MAGIC executions to support incremental processing,
# MAGIC restart and failure recovery.
# MAGIC
# MAGIC Deleting checkpoint information may cause
# MAGIC previously processed files to be ingested again.
# MAGIC
# MAGIC Schema and checkpoint storage must be protected
# MAGIC against unauthorized modification and deletion.

# COMMAND ----------

# 3. Create Bronze Ingestion State Volume

# Define fully qualified state Volume name
STATE_VOLUME_NAME = (
    f"{CATALOG}.{BRONZE_SCHEMA}.{STATE_VOLUME}"
)

# Create managed ingestion state Volume
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS
    {STATE_VOLUME_NAME}
    COMMENT 'Persistent Auto Loader schema and streaming checkpoint storage'
""")

print(f"PASS | Volume available: {STATE_VOLUME_NAME}")

# Retrieve Volume metadata
df_state_volume = spark.sql(f"""
    DESCRIBE VOLUME {STATE_VOLUME_NAME}
""")

volume_details = df_state_volume.first()

# Validate Volume registration
assert volume_details is not None, \
    "Ingestion state Volume metadata not found"

assert volume_details["name"] == STATE_VOLUME, \
    "Unexpected state Volume name"

assert volume_details["volume_type"].upper() == "MANAGED", \
    "Unexpected state Volume type"

print("PASS | Volume registration")
print("PASS | Volume type: MANAGED")

# Validate storage accessibility
dbutils.fs.ls(STATE_PATH)

print("PASS | State storage accessibility")

# Initialize schema directory
assert dbutils.fs.mkdirs(SCHEMA_LOCATION), \
    "Schema directory creation failed"

# Initialize checkpoint directory
assert dbutils.fs.mkdirs(CHECKPOINT_LOCATION), \
    "Checkpoint directory creation failed"

# Verify directory accessibility
dbutils.fs.ls(SCHEMA_LOCATION)
dbutils.fs.ls(CHECKPOINT_LOCATION)

print("PASS | Schema directory initialized")
print("PASS | Checkpoint directory initialized")

print("==========================================")
print(f"Schema location : {SCHEMA_LOCATION}")
print(f"Checkpoint      : {CHECKPOINT_LOCATION}")
print("==========================================")
print("BRONZE INGESTION STATE INITIALIZED")
print("==========================================")

# Display registered Volume metadata
display(df_state_volume)

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 4. Configure Auto Loader
# MAGIC
# MAGIC ### Purpose
# MAGIC Configure Databricks Auto Loader to incrementally
# MAGIC discover and ingest financial Parquet files from
# MAGIC the governed Landing Volume.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Configure cloudFiles as the streaming source.
# MAGIC - Specify Parquet as the incoming file format.
# MAGIC - Configure persistent schema storage.
# MAGIC - Enable recursive directory discovery.
# MAGIC - Include existing files during initial ingestion.
# MAGIC - Disable automatic processing of overwritten files.
# MAGIC - Configure schema evolution handling.
# MAGIC - Configure rescued data handling.
# MAGIC - Validate the resulting streaming DataFrame.
# MAGIC
# MAGIC ### Source Location
# MAGIC /Volumes/insurance_genie/landing/premium_files
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC A valid streaming DataFrame is configured
# MAGIC with the original financial transaction schema.
# MAGIC
# MAGIC No records are written to Bronze during
# MAGIC this configuration activity.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Auto Loader provides incremental file discovery
# MAGIC and scalable file ingestion.
# MAGIC
# MAGIC Schema evolution must be managed carefully
# MAGIC to prevent unexpected changes from affecting
# MAGIC downstream financial processing.
# MAGIC
# MAGIC Rescued data must be monitored and investigated
# MAGIC rather than silently ignored.
# MAGIC
# MAGIC Original Landing files should remain immutable.
# MAGIC
# MAGIC The streaming checkpoint will be configured
# MAGIC during the writeStream execution.

# COMMAND ----------

# 4. Configure Auto Loader

df_bronze_raw = (
    spark.readStream

    .format("cloudFiles")

    # Incoming file format
    .option(
        "cloudFiles.format",
        "parquet"
    )

    # Persistent schema management
    .option(
        "cloudFiles.schemaLocation",
        SCHEMA_LOCATION
    )

    # Discover files in nested directories
    .option(
        "recursiveFileLookup",
        "true"
    )

    # Process existing files during initial ingestion
    .option(
        "cloudFiles.includeExistingFiles",
        "true"
    )

    # Preserve immutable file ingestion behavior
    .option(
        "cloudFiles.allowOverwrites",
        "false"
    )

    # Handle newly discovered columns
    .option(
        "cloudFiles.schemaEvolutionMode",
        "addNewColumns"
    )

    # Capture rescued data
    .option(
        "rescuedDataColumn",
        "_rescued_data"
    )

    # Configure Landing source
    .load(LANDING_PATH)
)

# Validate streaming DataFrame
assert df_bronze_raw.isStreaming, \
    "Auto Loader DataFrame is not streaming"

print("PASS | Streaming DataFrame configured")

# Validate expected financial columns
required_columns = [
    "transaction_id",
    "policy_id",
    "source_system",
    "transaction_type",
    "accounting_period",
    "premium_amount",
    "currency_code",
    "batch_id"
]

missing_columns = [
    column for column in required_columns
    if column not in df_bronze_raw.columns
]

assert not missing_columns, \
    f"Missing required columns: {missing_columns}"

print("PASS | Required financial columns available")

# Validate financial precision
premium_type = (
    df_bronze_raw.schema["premium_amount"]
    .dataType.simpleString()
)

assert premium_type == "decimal(18,2)", \
    f"Unexpected premium data type: {premium_type}"

print(f"PASS | Premium data type: {premium_type}")

# Display inferred schema
print("==========================================")
print("AUTO LOADER INFERRED SCHEMA")
print("==========================================")

df_bronze_raw.printSchema()

print("==========================================")
print("AUTO LOADER CONFIGURATION: PASS")
print("Streaming ingestion has not started")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Enrich Bronze Ingestion Metadata
# MAGIC
# MAGIC ### Purpose
# MAGIC Enrich original financial transactions with
# MAGIC technical ingestion metadata to support
# MAGIC traceability, auditing, troubleshooting and
# MAGIC financial reconciliation.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Preserve all original financial columns.
# MAGIC - Preserve the Auto Loader rescued data column.
# MAGIC - Capture the original source file path.
# MAGIC - Capture the original source file name.
# MAGIC - Capture the source file size.
# MAGIC - Capture the file modification timestamp.
# MAGIC - Capture the Bronze ingestion timestamp.
# MAGIC - Identify the ingestion mechanism.
# MAGIC - Validate the enriched streaming schema.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC An enriched streaming DataFrame containing
# MAGIC original financial transactions and additional
# MAGIC technical ingestion metadata.
# MAGIC
# MAGIC No financial values are modified.
# MAGIC
# MAGIC No records are written during this activity.
# MAGIC
# MAGIC ### Production Consideration
# MAGIC File-level metadata provides traceability
# MAGIC between individual Bronze records and their
# MAGIC original Landing files.
# MAGIC
# MAGIC This information supports financial discrepancy
# MAGIC investigation, source file replay, operational
# MAGIC monitoring and audit requirements.
# MAGIC
# MAGIC Select individual fields from the hidden
# MAGIC _metadata column rather than persisting the
# MAGIC entire metadata structure.
# MAGIC
# MAGIC Preserve the original source ingestion timestamp
# MAGIC separately from the Bronze ingestion timestamp.

# COMMAND ----------

# 5. Enrich Bronze Ingestion Metadata

# Preserve original financial data
# and enrich technical ingestion metadata

df_bronze_enriched = (
    df_bronze_raw

    .withColumn(
        "source_file_path",
        F.col("_metadata.file_path")
    )

    .withColumn(
        "source_file_name",
        F.col("_metadata.file_name")
    )

    .withColumn(
        "source_file_size",
        F.col("_metadata.file_size")
    )

    .withColumn(
        "source_file_modification_time",
        F.col("_metadata.file_modification_time")
    )

    .withColumn(
        "bronze_ingestion_timestamp",
        F.current_timestamp()
    )

    .withColumn(
        "ingestion_method",
        F.lit("AUTO_LOADER")
    )
)

# Define expected technical metadata columns
metadata_columns = [
    "source_file_path",
    "source_file_name",
    "source_file_size",
    "source_file_modification_time",
    "bronze_ingestion_timestamp",
    "ingestion_method"
]

# Validate streaming DataFrame
assert df_bronze_enriched.isStreaming, \
    "Enriched DataFrame is not streaming"

print("PASS | Enriched streaming DataFrame")

# Validate metadata columns
for column in metadata_columns:

    assert column in df_bronze_enriched.columns, \
        f"Missing metadata column: {column}"

    print(f"PASS | Metadata column: {column}")

# Validate original columns are preserved
assert all(
    column in df_bronze_enriched.columns
    for column in df_bronze_raw.columns
), "Original financial columns missing"

print("PASS | Original financial columns preserved")

# Validate rescued data column
assert "_rescued_data" in df_bronze_enriched.columns, \
    "Rescued data column missing"

print("PASS | Rescued data column preserved")

# Validate premium precision
premium_type = (
    df_bronze_enriched.schema["premium_amount"]
    .dataType.simpleString()
)

assert premium_type == "decimal(18,2)", \
    "Financial precision changed"

print(f"PASS | Premium data type: {premium_type}")

# Display enriched schema
print("==========================================")
print("ENRICHED BRONZE SCHEMA")
print("==========================================")

df_bronze_enriched.printSchema()

print("==========================================")
print(f"Original columns : {len(df_bronze_raw.columns)}")
print(f"Metadata columns : {len(metadata_columns)}")
print(f"Total columns    : {len(df_bronze_enriched.columns)}")
print("==========================================")
print("BRONZE METADATA ENRICHMENT: PASS")
print("Ready for streaming ingestion")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 6. Execute Auto Loader Ingestion
# MAGIC
# MAGIC ### Purpose
# MAGIC Execute incremental financial file ingestion
# MAGIC using Databricks Auto Loader and persist the
# MAGIC original financial transactions into a governed
# MAGIC Bronze Delta table.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Use the enriched streaming DataFrame.
# MAGIC - Configure Delta as the target format.
# MAGIC - Configure append output mode.
# MAGIC - Configure persistent checkpoint storage.
# MAGIC - Enable compatible target schema evolution.
# MAGIC - Execute using the AvailableNow trigger.
# MAGIC - Wait for streaming execution to complete.
# MAGIC - Verify that the target Delta table exists.
# MAGIC
# MAGIC ### Target Table
# MAGIC insurance_genie.bronze.premium_transactions
# MAGIC
# MAGIC ### Checkpoint Location
# MAGIC /Volumes/insurance_genie/bronze/ingestion_state/checkpoints/premium_transactions
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Auto Loader execution: SUCCESS
# MAGIC - Bronze Delta table: Created
# MAGIC - Expected records: 10,000
# MAGIC - Expected GWP: 92,497,348.23 USD
# MAGIC - Streaming query: Terminated
# MAGIC
# MAGIC ### Production Consideration
# MAGIC AvailableNow processes available input data
# MAGIC incrementally and terminates automatically.
# MAGIC
# MAGIC Persistent checkpoints support incremental
# MAGIC processing and restart recovery.
# MAGIC
# MAGIC Append mode preserves incoming financial
# MAGIC transactions without replacing existing data.
# MAGIC
# MAGIC Auto Loader file tracking does not eliminate
# MAGIC business-level duplicate transactions.
# MAGIC
# MAGIC The checkpoint and target Delta table must
# MAGIC be managed together to maintain consistency.
# MAGIC
# MAGIC Actual persisted financial totals will be
# MAGIC independently validated in subsequent sections.

# COMMAND ----------

# 6. Execute Auto Loader Ingestion

from time import perf_counter

# Capture execution start time
start_time = perf_counter()

print("==========================================")
print("STARTING AUTO LOADER INGESTION")
print("==========================================")

print(f"Source path : {LANDING_PATH}")
print(f"Target table: {BRONZE_TABLE}")
print(f"Checkpoint  : {CHECKPOINT_LOCATION}")
print("Trigger     : AvailableNow")
print("Output mode : Append")

# Execute streaming ingestion
bronze_query = (
    df_bronze_enriched.writeStream

    .format("delta")

    .outputMode("append")

    .option(
        "checkpointLocation",
        CHECKPOINT_LOCATION
    )

    .option(
        "mergeSchema",
        "true"
    )

    .trigger(availableNow=True)

    .toTable(BRONZE_TABLE)
)

# Wait for streaming execution to complete
bronze_query.awaitTermination()

# Calculate execution duration
elapsed_seconds = perf_counter() - start_time

# Validate streaming execution status
assert not bronze_query.isActive, \
    "Streaming query is still active"

print("PASS | Streaming query completed")

# Validate persistent target table
assert spark.catalog.tableExists(BRONZE_TABLE), \
    "Bronze target table not found"

print("PASS | Bronze Delta table exists")

# Display execution summary
print("==========================================")
print("AUTO LOADER EXECUTION SUMMARY")
print("==========================================")

print(f"Target table      : {BRONZE_TABLE}")
print(f"Query ID          : {bronze_query.id}")
print(f"Run ID            : {bronze_query.runId}")
print(f"Query active      : {bronze_query.isActive}")
print(f"Execution seconds : {elapsed_seconds:.2f}")

print("==========================================")
print("AUTO LOADER INGESTION: SUCCESS")
print("Bronze table is ready for validation")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 7. Validate Persisted Bronze Data
# MAGIC
# MAGIC ### Purpose
# MAGIC Independently validate the financial transactions
# MAGIC persisted in the Bronze Delta table following
# MAGIC successful Auto Loader execution.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Read the persistent Bronze Delta table.
# MAGIC - Validate Delta table format and properties.
# MAGIC - Validate total record count.
# MAGIC - Validate unique financial transactions.
# MAGIC - Validate unique policies.
# MAGIC - Validate total gross written premium.
# MAGIC - Validate financial decimal precision.
# MAGIC - Validate batch and currency information.
# MAGIC - Validate source file traceability.
# MAGIC - Validate ingestion metadata completeness.
# MAGIC - Identify records containing rescued data.
# MAGIC - Display representative Bronze transactions.
# MAGIC
# MAGIC ### Target Table
# MAGIC insurance_genie.bronze.premium_transactions
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Total records: 10,000
# MAGIC - Unique transactions: 10,000
# MAGIC - Unique policies: 4,000
# MAGIC - Total GWP: 92,497,348.23 USD
# MAGIC - Distinct source files: 12
# MAGIC - Rescued records: 0
# MAGIC - Missing metadata records: 0
# MAGIC - Total columns: 21
# MAGIC - Table format: Delta
# MAGIC - Validation status: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Successful streaming execution does not
# MAGIC automatically guarantee financial accuracy
# MAGIC or data completeness.
# MAGIC
# MAGIC Persistent target data must be independently
# MAGIC validated before downstream consumption.
# MAGIC
# MAGIC Bronze preserves original financial records
# MAGIC and technical ingestion metadata.
# MAGIC
# MAGIC Business-level cleansing, deduplication and
# MAGIC financial corrections belong in Silver.
# MAGIC
# MAGIC Unexpected rescued data must be investigated
# MAGIC and handled according to data quality policies.

# COMMAND ----------

# 7. Validate Persisted Bronze Data

# Independently read persistent Bronze table
df_bronze = spark.table(BRONZE_TABLE)

assert not df_bronze.isStreaming, \
    "Expected a persistent batch DataFrame"

print("PASS | Persistent Bronze table readable")

# Validate Delta table properties
df_bronze_detail = spark.sql(
    f"DESCRIBE DETAIL {BRONZE_TABLE}"
)

table_detail = df_bronze_detail.first()

assert table_detail["format"] == "delta", \
    "Unexpected table format"

print("PASS | Table format: DELTA")

# Validate financial precision
premium_type = (
    df_bronze.schema["premium_amount"]
    .dataType.simpleString()
)

assert premium_type == "decimal(18,2)", \
    "Financial precision mismatch"

print(f"PASS | Premium data type: {premium_type}")

# Validate persisted column count
assert len(df_bronze.columns) == 21, \
    "Unexpected Bronze column count"

print(f"PASS | Total columns: {len(df_bronze.columns)}")

# Calculate persisted Bronze metrics
bronze_result = df_bronze.agg(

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

    F.countDistinct(
        "source_file_path"
    ).alias("distinct_source_files"),

    F.count(
        F.when(
            F.col("_rescued_data").isNotNull(),
            1
        )
    ).alias("rescued_records")

).first()

# Expected validation metrics
expected_metrics = {
    "total_records": EXPECTED_RECORDS,
    "unique_transactions": EXPECTED_TRANSACTIONS,
    "unique_policies": EXPECTED_POLICIES,
    "total_gwp": EXPECTED_GWP,
    "distinct_source_files": EXPECTED_FILES,
    "rescued_records": 0
}

# Validate persisted metrics
for metric, expected_value in expected_metrics.items():

    actual_value = bronze_result[metric]

    assert actual_value == expected_value, \
        f"{metric}: Expected {expected_value}, Actual {actual_value}"

    print(f"PASS | {metric}: {actual_value}")

# Validate batch and currency metadata
invalid_batch_records = (
    df_bronze
    .filter(
        F.col("batch_id").isNull() |
        F.col("currency_code").isNull() |
        F.col("source_system").isNull() |
        (F.col("batch_id") != BATCH_ID) |
        (F.col("currency_code") != CURRENCY_CODE) |
        (~F.col("source_system").isin(SOURCE_SYSTEMS))
    )
    .count()
)

assert invalid_batch_records == 0, \
    "Invalid batch, currency or source records"

print("PASS | Batch, currency and source metadata")

# Validate ingestion metadata completeness
missing_metadata_records = (
    df_bronze
    .filter(
        F.col("source_file_path").isNull() |
        F.col("source_file_name").isNull() |
        F.col("source_file_size").isNull() |
        (F.col("source_file_size") <= 0) |
        F.col("source_file_modification_time").isNull() |
        F.col("bronze_ingestion_timestamp").isNull() |
        F.col("ingestion_method").isNull() |
        (F.col("ingestion_method") != "AUTO_LOADER")
    )
    .count()
)

assert missing_metadata_records == 0, \
    "Incomplete or invalid ingestion metadata"

print(f"PASS | Missing or invalid metadata records: {missing_metadata_records}")

# Display source-specific Bronze metrics
display(
    df_bronze
    .groupBy("source_system")
    .agg(
        F.count("*").alias("total_records"),
        F.sum("premium_amount").alias("total_gwp"),
        F.countDistinct(
            "source_file_path"
        ).alias("source_files")
    )
    .orderBy("source_system")
)

# Display representative Bronze transactions
display(
    df_bronze.select(
        "transaction_id",
        "policy_id",
        "source_system",
        "premium_amount",
        "source_file_name",
        "bronze_ingestion_timestamp",
        "ingestion_method",
        "_rescued_data"
    ).limit(10)
)

print("==========================================")
print("BRONZE DELTA TABLE DETAILS")
print("==========================================")

print(f"Table name    : {BRONZE_TABLE}")
print(f"Format        : {table_detail['format']}")
print(f"Delta files   : {table_detail['numFiles']}")
print(f"Size in bytes : {table_detail['sizeInBytes']}")

print("==========================================")
print("PERSISTED BRONZE DATA VALIDATION: PASS")
print("Bronze data is ready for reconciliation")
print("==========================================")

# COMMAND ----------

F.countDistinct("source_file_path")

# COMMAND ----------

table_detail["numFiles"]

# COMMAND ----------

F.countDistinct(
    "source_system",
    "transaction_id"
)

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 8. Perform Landing-to-Bronze Financial Reconciliation
# MAGIC
# MAGIC ### Purpose
# MAGIC Perform aggregate and transaction-level financial
# MAGIC reconciliation between Landing and Bronze.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Compare record counts by source system.
# MAGIC - Compare GWP totals by source system.
# MAGIC - Validate transaction key uniqueness.
# MAGIC - Join Landing and Bronze using the composite
# MAGIC   financial transaction key.
# MAGIC - Identify missing and unexpected transactions.
# MAGIC - Identify premium amount discrepancies.
# MAGIC - Identify changes to original source attributes.
# MAGIC - Calculate financial variances.
# MAGIC - Validate that all transactions reconcile.
# MAGIC
# MAGIC ### Reconciliation Key
# MAGIC source_system + transaction_id
# MAGIC
# MAGIC ### Financial Variance
# MAGIC Bronze GWP minus Landing GWP
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Matched transactions: 10,000
# MAGIC - Missing transactions: 0
# MAGIC - Unexpected transactions: 0
# MAGIC - Premium mismatches: 0
# MAGIC - Attribute mismatches: 0
# MAGIC - Total GWP variance: 0.00 USD
# MAGIC - Reconciliation status: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Matching aggregate financial totals does not
# MAGIC guarantee transaction-level accuracy.
# MAGIC
# MAGIC Offsetting financial discrepancies can result
# MAGIC in zero aggregate variance.
# MAGIC
# MAGIC Transaction-level reconciliation provides
# MAGIC additional assurance of financial completeness
# MAGIC and accuracy.
# MAGIC
# MAGIC Validate key uniqueness before joining to
# MAGIC prevent many-to-many join multiplication.
# MAGIC
# MAGIC Use null-safe comparisons when validating
# MAGIC financial values and business attributes.

# COMMAND ----------

# 8. Perform Landing-to-Bronze Financial Reconciliation

# Read persistent Landing and Bronze data
df_landing = spark.read.parquet(*landing_paths)

df_bronze = spark.table(BRONZE_TABLE)

transaction_keys = [
    "source_system",
    "transaction_id"
]

# Validate transaction key integrity
for stage, df in [
    ("LANDING", df_landing),
    ("BRONZE", df_bronze)
]:

    null_keys = df.filter(
        F.col("source_system").isNull() |
        F.col("transaction_id").isNull()
    ).count()

    duplicate_keys = (
        df.groupBy(*transaction_keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    assert null_keys == 0, \
        f"{stage}: NULL transaction keys"

    assert duplicate_keys == 0, \
        f"{stage}: Duplicate transaction keys"

    print(f"PASS | {stage} transaction key integrity")


# ------------------------------------------------
# A. Aggregate financial reconciliation
# ------------------------------------------------

df_landing_summary = (
    df_landing
    .groupBy("source_system")
    .agg(
        F.count("*").alias("landing_records"),
        F.sum("premium_amount").alias("landing_gwp")
    )
)

df_bronze_summary = (
    df_bronze
    .groupBy("source_system")
    .agg(
        F.count("*").alias("bronze_records"),
        F.sum("premium_amount").alias("bronze_gwp")
    )
)

df_recon_summary = (
    df_landing_summary
    .join(
        df_bronze_summary,
        "source_system",
        "full_outer"
    )
    .fillna(
        0,
        subset=[
            "landing_records",
            "bronze_records",
            "landing_gwp",
            "bronze_gwp"
        ]
    )
    .withColumn(
        "record_variance",
        F.col("bronze_records") -
        F.col("landing_records")
    )
    .withColumn(
        "gwp_variance",
        F.col("bronze_gwp") -
        F.col("landing_gwp")
    )
    .withColumn(
        "reconciliation_status",
        F.when(
            (F.col("record_variance") == 0) &
            (F.col("gwp_variance") == 0),
            "PASS"
        ).otherwise("FAIL")
    )
)

display(
    df_recon_summary.orderBy("source_system")
)


# ------------------------------------------------
# B. Transaction-level reconciliation
# ------------------------------------------------

# Compare every original source attribute
attribute_columns = [
    column
    for column in df_landing.columns
    if column not in transaction_keys
    and column != "premium_amount"
]

# Build null-safe attribute comparison
attribute_match = F.lit(True)

for column in attribute_columns:

    attribute_match = (
        attribute_match &
        F.col(f"l.{column}").eqNullSafe(
            F.col(f"b.{column}")
        )
    )

# Full outer join retains unmatched transactions
df_transaction_recon = (
    df_landing.alias("l")
    .join(
        df_bronze.alias("b"),
        (
            F.col("l.source_system") ==
            F.col("b.source_system")
        ) &
        (
            F.col("l.transaction_id") ==
            F.col("b.transaction_id")
        ),
        "full_outer"
    )
    .select(
        F.coalesce(
            F.col("l.source_system"),
            F.col("b.source_system")
        ).alias("source_system"),

        F.coalesce(
            F.col("l.transaction_id"),
            F.col("b.transaction_id")
        ).alias("transaction_id"),

        F.col("l.premium_amount")
        .alias("landing_premium"),

        F.col("b.premium_amount")
        .alias("bronze_premium"),

        F.col("b.source_file_name"),

        F.when(
            F.col("b.transaction_id").isNull(),
            "MISSING_IN_BRONZE"
        )
        .when(
            F.col("l.transaction_id").isNull(),
            "UNEXPECTED_IN_BRONZE"
        )
        .when(
            ~F.col("l.premium_amount").eqNullSafe(
                F.col("b.premium_amount")
            ),
            "PREMIUM_MISMATCH"
        )
        .when(
            ~attribute_match,
            "ATTRIBUTE_MISMATCH"
        )
        .otherwise("MATCHED")
        .alias("reconciliation_status")
    )
    .withColumn(
        "premium_variance",
        F.coalesce(
            F.col("bronze_premium"),
            F.lit(0).cast("decimal(18,2)")
        ) -
        F.coalesce(
            F.col("landing_premium"),
            F.lit(0).cast("decimal(18,2)")
        )
    )
)


# ------------------------------------------------
# C. Reconciliation status summary
# ------------------------------------------------

df_status_summary = (
    df_transaction_recon
    .groupBy("reconciliation_status")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("premium_variance")
        .alias("total_premium_variance")
    )
)

display(df_status_summary)

# Identify financial discrepancies
df_recon_exceptions = (
    df_transaction_recon
    .filter(
        F.col("reconciliation_status") != "MATCHED"
    )
)

exception_count = df_recon_exceptions.count()

matched_count = (
    df_transaction_recon
    .filter(
        F.col("reconciliation_status") == "MATCHED"
    )
    .count()
)

failed_source_count = (
    df_recon_summary
    .filter(
        F.col("reconciliation_status") != "PASS"
    )
    .count()
)

total_variance = (
    df_transaction_recon
    .agg(
        F.sum("premium_variance").alias("variance")
    )
    .first()["variance"]
)

# Display exception details
display(df_recon_exceptions)

# Final reconciliation assertions
assert matched_count == EXPECTED_TRANSACTIONS, \
    "Matched transaction count mismatch"

assert exception_count == 0, \
    "Financial reconciliation exceptions detected"

assert failed_source_count == 0, \
    "Source-level financial reconciliation failed"

assert total_variance == Decimal("0.00"), \
    "Financial variance detected"

print("==========================================")
print("LANDING-TO-BRONZE RECONCILIATION SUMMARY")
print("==========================================")

print(f"Matched transactions : {matched_count}")
print(f"Exception count      : {exception_count}")
print(f"Failed source systems: {failed_source_count}")
print(f"Total GWP variance   : {total_variance}")

print("==========================================")
print("LANDING-TO-BRONZE RECONCILIATION: PASS")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 9. Validate Restart and Duplicate Prevention
# MAGIC
# MAGIC ### Purpose
# MAGIC Validate checkpoint-based restart behavior
# MAGIC and prevent reprocessing of previously
# MAGIC ingested Landing files.
# MAGIC
# MAGIC ### Processing Logic
# MAGIC - Capture existing Bronze financial metrics.
# MAGIC - Capture the original streaming query ID.
# MAGIC - Capture the original streaming run ID.
# MAGIC - Restart Auto Loader using the same checkpoint.
# MAGIC - Wait for AvailableNow execution to complete.
# MAGIC - Validate the streaming query identifiers.
# MAGIC - Read the persistent Bronze table again.
# MAGIC - Compare before and after financial metrics.
# MAGIC - Validate that no duplicate transactions
# MAGIC   were introduced.
# MAGIC
# MAGIC ### Expected Outcome
# MAGIC - Original Bronze records: 10,000
# MAGIC - Final Bronze records: 10,000
# MAGIC - Additional records: 0
# MAGIC - Duplicate transactions: 0
# MAGIC - Original GWP: 92,497,348.23 USD
# MAGIC - Final GWP: 92,497,348.23 USD
# MAGIC - GWP variance: 0.00 USD
# MAGIC - Query ID: Unchanged
# MAGIC - Run ID: Changed
# MAGIC - Restart validation: PASS
# MAGIC
# MAGIC ### Production Consideration
# MAGIC Persistent checkpoints allow Auto Loader
# MAGIC to track previously processed files across
# MAGIC streaming query restarts.
# MAGIC
# MAGIC Checkpoint-based file tracking does not
# MAGIC eliminate business-level duplicate records
# MAGIC delivered through different source files.
# MAGIC
# MAGIC Checkpoint and target table consistency
# MAGIC must be maintained during recovery.
# MAGIC
# MAGIC This test validates a normal restart with
# MAGIC no new input files. Failure recovery and
# MAGIC new-file incremental processing require
# MAGIC additional testing.

# COMMAND ----------

# 9. Validate Restart and Duplicate Prevention

from time import perf_counter

# ------------------------------------------------
# A. Capture existing Bronze financial metrics
# ------------------------------------------------

def get_bronze_metrics():

    return (
        spark.table(BRONZE_TABLE)
        .agg(
            F.count("*")
            .alias("total_records"),

            F.countDistinct(
                "source_system",
                "transaction_id"
            ).alias("unique_transactions"),

            F.sum("premium_amount")
            .alias("total_gwp"),

            F.countDistinct("source_file_path")
            .alias("distinct_source_files")
        )
        .first()
    )


before_metrics = get_bronze_metrics()

# Capture original execution identifiers
original_query_id = str(bronze_query.id)
original_run_id = str(bronze_query.runId)

# Validate original financial baseline
assert before_metrics["total_records"] == EXPECTED_RECORDS
assert before_metrics["unique_transactions"] == EXPECTED_TRANSACTIONS
assert before_metrics["total_gwp"] == EXPECTED_GWP
assert before_metrics["distinct_source_files"] == EXPECTED_FILES

print("==========================================")
print("BEFORE RESTART")
print("==========================================")

print(f"Records  : {before_metrics['total_records']}")
print(f"GWP      : {before_metrics['total_gwp']}")
print(f"Files    : {before_metrics['distinct_source_files']}")
print(f"Query ID : {original_query_id}")
print(f"Run ID   : {original_run_id}")


# ------------------------------------------------
# B. Restart Auto Loader using the same checkpoint
# ------------------------------------------------

start_time = perf_counter()

print("==========================================")
print("RESTARTING AUTO LOADER")
print("==========================================")

bronze_restart_query = (
    df_bronze_enriched.writeStream

    .format("delta")

    .outputMode("append")

    .option(
        "checkpointLocation",
        CHECKPOINT_LOCATION
    )

    .option(
        "mergeSchema",
        "true"
    )

    .trigger(availableNow=True)

    .toTable(BRONZE_TABLE)
)

# Wait for restart execution to complete
bronze_restart_query.awaitTermination()

restart_duration = perf_counter() - start_time

assert not bronze_restart_query.isActive, \
    "Restart query is still active"

print("PASS | Restart execution completed")


# ------------------------------------------------
# C. Validate streaming query identifiers
# ------------------------------------------------

restart_query_id = str(bronze_restart_query.id)
restart_run_id = str(bronze_restart_query.runId)

assert restart_query_id == original_query_id, \
    "Streaming query ID changed unexpectedly"

assert restart_run_id != original_run_id, \
    "Streaming run ID did not change"

print("PASS | Query ID unchanged")
print("PASS | Run ID changed")


# ------------------------------------------------
# D. Validate persisted Bronze data after restart
# ------------------------------------------------

after_metrics = get_bronze_metrics()

for metric in [
    "total_records",
    "unique_transactions",
    "total_gwp",
    "distinct_source_files"
]:

    assert after_metrics[metric] == before_metrics[metric], \
        f"Restart validation failed: {metric}"

    print(f"PASS | {metric}: {after_metrics[metric]}")


# ------------------------------------------------
# E. Calculate record and financial variances
# ------------------------------------------------

additional_records = (
    after_metrics["total_records"] -
    before_metrics["total_records"]
)

gwp_variance = (
    after_metrics["total_gwp"] -
    before_metrics["total_gwp"]
)

duplicate_records = (
    after_metrics["total_records"] -
    after_metrics["unique_transactions"]
)

assert additional_records == 0, \
    "Previously processed records were reingested"

assert duplicate_records == 0, \
    "Duplicate financial transactions detected"

assert gwp_variance == Decimal("0.00"), \
    "Financial variance detected after restart"


# ------------------------------------------------
# F. Display final restart validation summary
# ------------------------------------------------

print("==========================================")
print("AUTO LOADER RESTART VALIDATION SUMMARY")
print("==========================================")

print(f"Original records   : {before_metrics['total_records']}")
print(f"Final records      : {after_metrics['total_records']}")
print(f"Additional records : {additional_records}")
print(f"Duplicate records  : {duplicate_records}")
print(f"Original GWP       : {before_metrics['total_gwp']}")
print(f"Final GWP          : {after_metrics['total_gwp']}")
print(f"GWP variance       : {gwp_variance}")

print("------------------------------------------")

print(f"Original query ID  : {original_query_id}")
print(f"Restart query ID   : {restart_query_id}")
print(f"Original run ID    : {original_run_id}")
print(f"Restart run ID     : {restart_run_id}")
print(f"Execution seconds  : {restart_duration:.2f}")

print("==========================================")
print("AUTO LOADER RESTART VALIDATION: PASS")
print("BRONZE INGESTION NOTEBOOK COMPLETED")
print("==========================================")

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

