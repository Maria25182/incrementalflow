"""
Example: Multi-Source Incremental Load

Real-world scenario: Loading insurance policies from multiple sources
(ACSELE, Cardiff, SERVIALFA) and consolidating into a single silver table.

This is based on your actual work with insurance data processing.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, trim, upper, when, current_timestamp
from incrementalflow import IncrementalLoader
from incrementalflow.validators import DataQualityRule

# Initialize Spark
spark = (SparkSession.builder
    .appName("MultiSource_Insurance_Policies")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate())


# Transformation functions for each source
def standardize_acsele_data(df):
    """Standardize ACSELE format to common schema"""
    return (df
        .withColumnRenamed("pol_id", "poliza_id")
        .withColumnRenamed("pol_num", "numero_poliza")
        .withColumnRenamed("customer_name", "nombre_asegurado")
        .withColumnRenamed("pol_status", "estado")
        .withColumnRenamed("pol_date", "fecha_poliza")
        .withColumnRenamed("update_date", "fecha_actualizacion")
        .withColumn("fuente", lit("ACSELE"))
        .withColumn("procesado_en", current_timestamp())
    )


def standardize_cardiff_data(df):
    """Standardize Cardiff format to common schema"""
    return (df
        .withColumnRenamed("policy_id", "poliza_id")
        .withColumnRenamed("policy_number", "numero_poliza")
        .withColumnRenamed("insured_name", "nombre_asegurado")
        .withColumnRenamed("status", "estado")
        .withColumnRenamed("policy_date", "fecha_poliza")
        .withColumnRenamed("last_modified", "fecha_actualizacion")
        .withColumn("fuente", lit("CARDIFF"))
        .withColumn("procesado_en", current_timestamp())
    )


def standardize_servialfa_data(df):
    """Standardize SERVIALFA format to common schema"""
    return (df
        .withColumnRenamed("id_poliza", "poliza_id")
        .withColumnRenamed("nro_poliza", "numero_poliza")
        .withColumnRenamed("asegurado", "nombre_asegurado")
        .withColumnRenamed("status_poliza", "estado")
        .withColumnRenamed("fecha_emision", "fecha_poliza")
        .withColumnRenamed("fecha_modificacion", "fecha_actualizacion")
        .withColumn("fuente", lit("SERVIALFA"))
        .withColumn("procesado_en", current_timestamp())
    )


def clean_common_fields(df):
    """Clean and standardize common fields across all sources"""
    return (df
        .withColumn("numero_poliza", trim(col("numero_poliza")))
        .withColumn("nombre_asegurado", upper(trim(col("nombre_asegurado"))))
        .withColumn("estado", upper(trim(col("estado"))))
        # Normalize status values
        .withColumn(
            "estado_normalizado",
            when(col("estado").isin("ACTIVA", "ACTIVE", "VIGENTE"), "ACTIVA")
            .when(col("estado").isin("ANULADA", "CANCELLED", "CANCELADA"), "ANULADA")
            .when(col("estado").isin("VENCIDA", "EXPIRED"), "VENCIDA")
            .otherwise(col("estado"))
        )
    )


def filter_valid_policies(df):
    """Filter out invalid policies"""
    return (df
        .filter(col("poliza_id").isNotNull())
        .filter(col("numero_poliza").isNotNull())
        .filter(col("fecha_poliza").isNotNull())
        # Exclude explicitly cancelled/annulled policies
        .filter(col("estado_normalizado") != "ANULADA")
    )


# Source 1: ACSELE
print("\n📥 Loading from ACSELE...")
loader_acsele = IncrementalLoader(
    spark=spark,
    source="bronze.acsele_policies",
    target="silver.policies_consolidated",
    watermark_column="fecha_actualizacion",
    keys=["poliza_id"],
    mode="upsert",
    lookback_days=1,  # Check yesterday for late arrivals
    transformations=[
        standardize_acsele_data,
        clean_common_fields,
        filter_valid_policies
    ],
    quality_rules=[
        DataQualityRule.no_nulls(["poliza_id", "numero_poliza"]),
        DataQualityRule.no_duplicates(["poliza_id"])
    ],
    enable_z_ordering=True
)

result_acsele = loader_acsele.run()
print(f"✅ ACSELE: {result_acsele.records_processed:,} records processed")


# Source 2: Cardiff
print("\n📥 Loading from Cardiff...")
loader_cardiff = IncrementalLoader(
    spark=spark,
    source="bronze.cardiff_policies",
    target="silver.policies_consolidated",
    watermark_column="fecha_actualizacion",
    keys=["poliza_id"],
    mode="upsert",
    lookback_days=1,
    transformations=[
        standardize_cardiff_data,
        clean_common_fields,
        filter_valid_policies
    ],
    quality_rules=[
        DataQualityRule.no_nulls(["poliza_id", "numero_poliza"]),
        DataQualityRule.no_duplicates(["poliza_id"])
    ],
    enable_z_ordering=True
)

result_cardiff = loader_cardiff.run()
print(f"✅ Cardiff: {result_cardiff.records_processed:,} records processed")


# Source 3: SERVIALFA
print("\n📥 Loading from SERVIALFA...")
loader_servialfa = IncrementalLoader(
    spark=spark,
    source="bronze.servialfa_policies",
    target="silver.policies_consolidated",
    watermark_column="fecha_actualizacion",
    keys=["poliza_id"],
    mode="upsert",
    lookback_days=1,
    transformations=[
        standardize_servialfa_data,
        clean_common_fields,
        filter_valid_policies
    ],
    quality_rules=[
        DataQualityRule.no_nulls(["poliza_id", "numero_poliza"]),
        DataQualityRule.no_duplicates(["poliza_id"])
    ],
    enable_z_ordering=True
)

result_servialfa = loader_servialfa.run()
print(f"✅ SERVIALFA: {result_servialfa.records_processed:,} records processed")


# Summary
print("\n" + "=" * 70)
print("📊 MULTI-SOURCE LOAD SUMMARY")
print("=" * 70)

total_processed = (
    result_acsele.records_processed +
    result_cardiff.records_processed +
    result_servialfa.records_processed
)

print(f"\n✅ Total records processed: {total_processed:,}")
print(f"   - ACSELE: {result_acsele.records_processed:,}")
print(f"   - Cardiff: {result_cardiff.records_processed:,}")
print(f"   - SERVIALFA: {result_servialfa.records_processed:,}")

# Verify consolidated table
consolidated_df = spark.table("silver.policies_consolidated")
print(f"\n📈 Total policies in silver: {consolidated_df.count():,}")

# Show distribution by source
print("\n📊 Distribution by source:")
consolidated_df.groupBy("fuente").count().show()

# Show distribution by status
print("📊 Distribution by status:")
consolidated_df.groupBy("estado_normalizado").count().show()

print("\n✨ Multi-source consolidation completed successfully!")


# Advanced: Detect conflicts between sources
print("\n🔍 Checking for conflicts between sources...")

conflicts_df = (consolidated_df
    .groupBy("numero_poliza")
    .agg(
        {"fuente": "collect_set", "estado_normalizado": "collect_set"}
    )
    .filter("size(collect_set(fuente)) > 1")  # Same policy in multiple sources
)

conflicts_count = conflicts_df.count()
if conflicts_count > 0:
    print(f"⚠️  Found {conflicts_count} policies present in multiple sources")
    conflicts_df.show(10, truncate=False)
else:
    print("✅ No conflicts detected - each policy has a single source")

print("\n" + "=" * 70)
