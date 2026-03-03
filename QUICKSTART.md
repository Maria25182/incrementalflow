# QuickStart Guide

Get IncrementalFlow running in 30 minutes.

## Prerequisites

- Python 3.8+
- Basic PySpark knowledge
- Access to a Spark environment (local or cluster)

## Installation

```bash
pip install incrementalflow
```

If you're using Delta Lake:

```bash
pip install incrementalflow delta-spark
```

## Your First Incremental Load

Let's build a simple bronze-to-silver pipeline.

### Step 1: Create Sample Data

```python
from pyspark.sql import SparkSession
from datetime import datetime

spark = SparkSession.builder.appName("QuickStart").getOrCreate()

# Create sample bronze data
data = [
    (1, "user001@email.com", "John", datetime(2024, 1, 1)),
    (2, "user002@email.com", "Jane", datetime(2024, 1, 1)),
    (3, "user003@email.com", "Bob", datetime(2024, 1, 2)),
]

df = spark.createDataFrame(data, ["id", "email", "name", "updated_at"])
df.write.mode("overwrite").saveAsTable("bronze.users")
```

### Step 2: Set Up the Loader

```python
from incrementalflow import IncrementalLoader

loader = IncrementalLoader(
    spark=spark,
    source="bronze.users",
    target="silver.users",
    watermark_column="updated_at",
    keys=["id"],
    mode="upsert"
)
```

### Step 3: Run It

```python
result = loader.run()

print(f"Processed: {result.records_processed}")
print(f"New watermark: {result.new_watermark}")
```

First run processes all 3 records.

### Step 4: Add More Data

```python
# Add new records
new_data = [
    (3, "bob_updated@email.com", "Bob Smith", datetime(2024, 1, 3)),  # Update
    (4, "user004@email.com", "Alice", datetime(2024, 1, 3)),  # New
]

df_new = spark.createDataFrame(new_data, ["id", "email", "name", "updated_at"])
df_new.write.mode("append").saveAsTable("bronze.users")
```

### Step 5: Run Again

```python
result = loader.run()

print(f"Processed: {result.records_processed}")  # Only processes new/updated records
print(f"Inserted: {result.records_inserted}")
print(f"Updated: {result.records_updated}")
```

Second run processes only the 2 new records. The watermark system automatically filtered out records with `updated_at <= 2024-01-02`.

## Adding Transformations

Let's clean the data before loading:

```python
from pyspark.sql.functions import trim, upper, col

def clean_email(df):
    return df.withColumn("email", trim(upper(col("email"))))

def add_full_name(df):
    return df.withColumn("full_name", col("name"))

loader = IncrementalLoader(
    spark=spark,
    source="bronze.users",
    target="silver.users_clean",
    watermark_column="updated_at",
    keys=["id"],
    mode="upsert",
    transformations=[clean_email, add_full_name]  # Applied in order
)

loader.run()
```

## Adding Validation

Prevent bad data from reaching silver:

```python
from incrementalflow.validators import DataQualityRule

loader = IncrementalLoader(
    spark=spark,
    source="bronze.users",
    target="silver.users_clean",
    watermark_column="updated_at",
    keys=["id"],
    mode="upsert",
    quality_rules=[
        DataQualityRule.no_nulls(["id", "email"]),
        DataQualityRule.no_duplicates(["id"]),
        DataQualityRule.value_range("id", min_val=1)
    ]
)

# If any rule fails, the load stops
result = loader.run()
```

## Working with Partitioned Tables

If your data is partitioned by date:

```python
loader = IncrementalLoader(
    spark=spark,
    source="bronze.events",
    target="silver.events",
    watermark_column="event_date",
    keys=["event_id"],
    mode="upsert",
    partition_columns=["event_date"]  # Optimizes partition pruning
)
```

## Backfilling Data

Need to reprocess a specific date range?

```python
from datetime import datetime

loader.run(
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 1, 31),
    mode_override="replace"  # Replace existing data in this range
)
```

## Production Setup

For production, you'll want more control:

```python
import logging
from incrementalflow import IncrementalLoader
from incrementalflow.validators import DataQualityRule
from incrementalflow.watermark import ControlTableWatermarkStore

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Use a control table for watermarks
watermark_store = ControlTableWatermarkStore(
    spark, 
    control_table="etl.watermarks"
)

# Production loader
loader = IncrementalLoader(
    spark=spark,
    source="bronze.transactions",
    target="silver.transactions",
    watermark_column="transaction_date",
    keys=["transaction_id"],
    mode="upsert",
    
    # Watermark management
    watermark_store=watermark_store,
    lookback_days=3,  # Handle late arrivals
    
    # Quality checks
    quality_rules=[
        DataQualityRule.no_nulls(["transaction_id", "amount"]),
        DataQualityRule.no_duplicates(["transaction_id"]),
        DataQualityRule.value_range("amount", min_val=0)
    ],
    
    # Performance
    partition_columns=["transaction_date"],
    enable_z_ordering=True,
    enable_auto_optimize=True
)

try:
    result = loader.run()
    logger.info(f"Successfully processed {result.records_processed} records")
    logger.info(f"Watermark updated to {result.new_watermark}")
except Exception as e:
    logger.error(f"Load failed: {e}")
    raise
```

## Common Patterns

### Pattern 1: Multi-Source Consolidation

```python
sources = ["source_a", "source_b", "source_c"]

for source in sources:
    loader = IncrementalLoader(
        source=f"bronze.{source}_data",
        target="silver.consolidated_data",
        watermark_column="updated_at",
        keys=["record_id"],
        mode="upsert"
    )
    result = loader.run()
    print(f"{source}: {result.records_processed} processed")
```

### Pattern 2: Bronze → Silver → Gold

```python
# Bronze to Silver
loader_silver = IncrementalLoader(
    source="bronze.raw_data",
    target="silver.clean_data",
    watermark_column="loaded_at",
    keys=["id"],
    mode="upsert",
    transformations=[clean_data, standardize_format]
)
loader_silver.run()

# Silver to Gold
loader_gold = IncrementalLoader(
    source="silver.clean_data",
    target="gold.aggregated_data",
    watermark_column="processed_at",
    keys=["customer_id", "date"],
    mode="upsert",
    transformations=[aggregate_metrics]
)
loader_gold.run()
```

### Pattern 3: Tables Without Timestamps

```python
from pyspark.sql.functions import current_timestamp

# Add timestamp when reading from bronze
df = spark.table("bronze.no_timestamp_table")
df_with_ts = df.withColumn("loaded_at", current_timestamp())

loader = IncrementalLoader(
    source_df=df_with_ts,
    target="silver.with_timestamp",
    watermark_column="loaded_at",
    keys=["id"],
    mode="upsert"
)
loader.run()
```

## Next Steps

Now that you have the basics:

1. **Read the full README** for all available options
2. **Check the examples folder** for more complex scenarios
3. **Join the discussion** on GitHub for questions and tips

## Troubleshooting

**Problem: "Table not found" error**

Make sure your source table exists:
```python
spark.sql("SHOW TABLES").show()
```

**Problem: Watermark not updating**

Check that your watermark column exists and has the right type:
```python
df = spark.table("bronze.my_table")
df.printSchema()
```

**Problem: Duplicate records**

Verify your keys are unique:
```python
df.groupBy("id").count().filter("count > 1").show()
```

**Problem: Performance issues**

Add partitioning and enable optimization:
```python
loader = IncrementalLoader(
    ...
    partition_columns=["date"],
    enable_z_ordering=True,
    enable_auto_optimize=True
)
```

## Getting Help

- **Documentation**: Full API docs in README
- **Examples**: Check the examples/ folder
- **Issues**: Report bugs on GitHub
- **Discussions**: Ask questions on GitHub Discussions

## What's Next?

Check out these resources:

- **Advanced configuration** in the README
- **Real-world examples** in examples/
- **API reference** for all options
- **Best practices** guide (coming soon)

Happy data engineering!
