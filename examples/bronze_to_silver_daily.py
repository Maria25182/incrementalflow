"""
Example: Daily Incremental Load from Bronze to Silver

This is a typical use case: processing new data from a Bronze layer
and loading it into a clean Silver table with deduplication and quality checks.

Scenario:
- Source: bronze.transactions (raw data landing daily)
- Target: silver.transactions_clean (cleaned, deduplicated data)
- Watermark: transaction_date column
- Mode: Upsert (handle late arrivals and corrections)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, when, regexp_replace, current_timestamp
from incrementalflow import IncrementalLoader
from incrementalflow.validators import DataQualityRule

# Initialize Spark
spark = (SparkSession.builder
    .appName("BronzeToSilver_Transactions")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate())


# Define transformation functions
def clean_transaction_data(df):
    """Clean and standardize transaction data"""
    return (df
        .withColumn("customer_id", trim(col("customer_id")))
        .withColumn("product_code", upper(trim(col("product_code"))))
        .withColumn("status", upper(trim(col("status"))))
        # Remove invalid characters from phone
        .withColumn("phone", regexp_replace(col("phone"), r'[^\d]', ''))
        # Add audit columns
        .withColumn("processed_at", current_timestamp())
    )


def filter_valid_transactions(df):
    """Filter out invalid transactions"""
    return (df
        .filter(col("amount") > 0)  # Positive amounts only
        .filter(col("quantity") > 0)  # Positive quantity only
        .filter(col("status").isin("COMPLETED", "PENDING", "PROCESSING"))  # Valid statuses
        .filter(col("customer_id").isNotNull())  # Must have customer
    )


def enrich_transaction_data(df):
    """Add calculated fields"""
    return (df
        .withColumn("total_value", col("amount") * col("quantity"))
        .withColumn(
            "priority",
            when(col("amount") > 10000, "HIGH")
            .when(col("amount") > 1000, "MEDIUM")
            .otherwise("LOW")
        )
    )


# Configure the incremental loader
loader = IncrementalLoader(
    spark=spark,
    source="bronze.transactions",
    target="silver.transactions_clean",
    
    # Incremental configuration
    watermark_column="transaction_date",
    keys=["transaction_id"],  # Primary key for upsert
    mode="upsert",
    
    # Handle late arriving data (look back 3 days)
    lookback_days=3,
    
    # Apply transformations in order
    transformations=[
        clean_transaction_data,
        filter_valid_transactions,
        enrich_transaction_data
    ],
    
    # Data quality rules
    quality_rules=[
        DataQualityRule.no_nulls(["transaction_id", "customer_id", "transaction_date"]),
        DataQualityRule.no_duplicates(["transaction_id"]),
        DataQualityRule.value_range("amount", min_val=0, max_val=1000000),
        DataQualityRule.row_count(min_rows=1),  # At least 1 record
    ],
    
    # Optimization
    enable_z_ordering=True,
    enable_auto_optimize=True
)


# Execute the incremental load
print("🚀 Starting incremental load: bronze.transactions → silver.transactions_clean")
print("=" * 70)

result = loader.run()

# Print results
print("\n✅ Load completed successfully!")
print(f"📊 Records processed: {result.records_processed:,}")
print(f"➕ Records inserted: {result.records_inserted:,}")
print(f"🔄 Records updated: {result.records_updated:,}")
print(f"⏰ Old watermark: {result.old_watermark}")
print(f"⏰ New watermark: {result.new_watermark}")
print(f"⏱️  Execution time: {result.execution_time_seconds:.2f}s")

print("\n" + "=" * 70)


# Example of backfilling a specific date range
print("\n🔙 Example: Backfill last 7 days")
from datetime import datetime, timedelta

end_date = datetime.now()
start_date = end_date - timedelta(days=7)

backfill_result = loader.run(
    start_date=start_date,
    end_date=end_date,
    mode_override="replace"  # Replace existing data in this range
)

print(f"✅ Backfill completed: {backfill_result.records_processed:,} records")


# Verify the results
print("\n📈 Verifying loaded data...")
silver_df = spark.table("silver.transactions_clean")
print(f"Total records in silver: {silver_df.count():,}")
print(f"Date range: {silver_df.agg({'transaction_date': 'min'}).collect()[0][0]} to {silver_df.agg({'transaction_date': 'max'}).collect()[0][0]}")

print("\n✨ All done! Your incremental pipeline is working.")
