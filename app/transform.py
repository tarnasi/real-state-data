"""
transform.py  —  Phase 2: Bronze → Silver
------------------------------------------
Reads raw Parquet files from MinIO (Bronze zone),
applies cleaning + enrichment transformations,
writes clean Parquet back to MinIO (Silver zone).

Bronze:  uae-realestate-raw/listings/year=.../month=.../day=.../
Silver:  uae-realestate-processed/listings_clean/

Run locally (with Docker infra up):
    python spark/transform.py

Run inside Spark container:
    spark-submit --master local[*] transform.py
"""

import os
import sys
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, TimestampType
)


# ─── Config ──────────────────────────────────────────────────────────────────

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS   = os.getenv("MINIO_ACCESS",   "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_SECRET",   "minioadmin123")

BRONZE_PATH = "s3a://uae-realestate-raw/listings/"
SILVER_PATH = "s3a://uae-realestate-processed/listings_clean/"


# ─── Spark session with S3A (MinIO) connector ────────────────────────────────

def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("UAE-RealEstate-Bronze-to-Silver")
        .master("local[*]")
        # S3A connector jars — pulled from Maven at first run
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.4.1,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.780"
        )
        # MinIO S3-compatible endpoint
        .config("spark.hadoop.fs.s3a.endpoint",            MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key",          MINIO_ACCESS)
        .config("spark.hadoop.fs.s3a.secret.key",          MINIO_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access",   "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # Performance
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled",   "true")
        # Silence noisy AWS SDK logs
        .config("spark.driver.extraJavaOptions",
                "-Dlog4j.logger.com.amazonaws=ERROR")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ─── Step 1: Read Bronze ──────────────────────────────────────────────────────

def read_bronze(spark: SparkSession) -> DataFrame:
    print(f"\n[READ] Loading Bronze layer from: {BRONZE_PATH}")
    df = spark.read.parquet(BRONZE_PATH)
    print(f"[READ] Raw row count:    {df.count():,}")
    print(f"[READ] Raw column count: {len(df.columns)}")
    print(f"[READ] Columns: {df.columns}")
    return df


# ─── Step 2: Standardise column names ────────────────────────────────────────

def standardise_columns(df: DataFrame) -> DataFrame:
    """
    Normalise column names to snake_case.
    Different Kaggle/DLD exports use varying conventions.
    """
    print("\n[CLEAN] Standardising column names...")

    rename_map = {
        # DLD / Dubai Pulse naming
        "instance_date":         "transaction_date",
        "trans_group":           "transaction_group",
        "procedure_name":        "transaction_type",
        "property_type_en":      "property_type",
        "property_sub_type_en":  "property_subtype",
        "property_usage_en":     "property_usage",
        "reg_type_en":           "registration_type",
        "area_en":               "area_name",
        "actual_worth":          "price_aed",
        "procedure_area":        "area_sqft",
        "meter_sale_price":      "price_per_sqft",
        "rooms_en":              "bedrooms",
        "nearest_metro_en":      "nearest_metro",
        "nearest_mall_en":       "nearest_mall",
        "nearest_landmark_en":   "nearest_landmark",

        # Kaggle dataset naming
        "price":                 "price_aed",
        "size":                  "area_sqft",
        "location":              "area_name",
        "type":                  "property_type",
        "date":                  "transaction_date",
    }

    for old, new in rename_map.items():
        if old in df.columns:
            df = df.withColumnRenamed(old, new)

    return df


# ─── Step 3: Cast to proper types ─────────────────────────────────────────────

def cast_types(df: DataFrame) -> DataFrame:
    print("[CLEAN] Casting column types...")

    type_map = {
        "price_aed":          DoubleType(),
        "area_sqft":          DoubleType(),
        "price_per_sqft":     DoubleType(),
        "bedrooms":           StringType(),   # "Studio", "1", "2" etc — keep as string
        "transaction_date":   TimestampType(),
    }

    for col_name, dtype in type_map.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, F.col(col_name).cast(dtype))

    return df


# ─── Step 4: Drop nulls and junk rows ─────────────────────────────────────────

def drop_invalid_rows(df: DataFrame) -> DataFrame:
    print("[CLEAN] Dropping invalid rows...")
    before = df.count()

    # Must have at minimum: a price and an area
    critical_cols = [c for c in ["price_aed", "area_sqft"] if c in df.columns]
    df = df.dropna(subset=critical_cols)

    # Remove zero-price and zero-area rows (data entry errors)
    if "price_aed" in df.columns:
        df = df.filter(F.col("price_aed") > 0)
    if "area_sqft" in df.columns:
        df = df.filter(F.col("area_sqft") > 0)

    after = df.count()
    print(f"[CLEAN] Dropped {before - after:,} invalid rows ({before:,} → {after:,})")
    return df


# ─── Step 5: Remove statistical outliers ─────────────────────────────────────

def remove_outliers(df: DataFrame) -> DataFrame:
    """
    Remove extreme outliers using IQR method on price and area.
    This is standard practice before loading to a warehouse.
    """
    print("[CLEAN] Removing price/area outliers...")
    before = df.count()

    for col_name in ["price_aed", "area_sqft"]:
        if col_name not in df.columns:
            continue

        quantiles = df.stat.approxQuantile(col_name, [0.01, 0.99], 0.01)
        q01, q99 = quantiles[0], quantiles[1]
        df = df.filter(
            (F.col(col_name) >= q01) & (F.col(col_name) <= q99)
        )

    after = df.count()
    print(f"[CLEAN] Removed {before - after:,} outlier rows ({before:,} → {after:,})")
    return df


# ─── Step 6: Normalise text fields ───────────────────────────────────────────

def normalise_text(df: DataFrame) -> DataFrame:
    print("[CLEAN] Normalising text fields...")

    # Trim whitespace from all string columns
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    for col_name in string_cols:
        df = df.withColumn(col_name, F.trim(F.col(col_name)))

    # Normalise property_type to Title Case
    if "property_type" in df.columns:
        df = df.withColumn(
            "property_type",
            F.initcap(F.lower(F.col("property_type")))
        )

    # Normalise area_name — remove extra spaces, title case
    if "area_name" in df.columns:
        df = df.withColumn(
            "area_name",
            F.initcap(F.regexp_replace(F.col("area_name"), r"\s+", " "))
        )

    # Standardise bedroom values
    if "bedrooms" in df.columns:
        df = df.withColumn(
            "bedrooms",
            F.when(F.lower(F.col("bedrooms")).rlike("studio"), "Studio")
             .when(F.col("bedrooms").rlike(r"^\d+$"),          F.col("bedrooms"))
             .otherwise("Other")
        )

    return df


# ─── Step 7: Enrich with derived columns ──────────────────────────────────────

def enrich(df: DataFrame) -> DataFrame:
    print("[ENRICH] Adding derived columns...")

    # Price per sqft (if not already present)
    if "price_aed" in df.columns and "area_sqft" in df.columns:
        if "price_per_sqft" not in df.columns:
            df = df.withColumn(
                "price_per_sqft",
                F.round(F.col("price_aed") / F.col("area_sqft"), 2)
            )

    # Price bucket (for easy dashboard filtering)
    if "price_aed" in df.columns:
        df = df.withColumn(
            "price_bucket",
            F.when(F.col("price_aed") <  500_000,   "< 500K")
             .when(F.col("price_aed") <  1_000_000, "500K–1M")
             .when(F.col("price_aed") <  2_000_000, "1M–2M")
             .when(F.col("price_aed") <  5_000_000, "2M–5M")
             .otherwise("> 5M")
        )

    # Year and month extracted from transaction_date
    if "transaction_date" in df.columns:
        df = (
            df
            .withColumn("transaction_year",  F.year("transaction_date"))
            .withColumn("transaction_month", F.month("transaction_date"))
            .withColumn("transaction_quarter",
                        F.concat(F.lit("Q"),
                                 F.ceil(F.month("transaction_date") / 3).cast("string")))
        )

    # Pipeline metadata
    df = df.withColumn("_processed_at", F.current_timestamp())

    return df


# ─── Step 8: Dedup ────────────────────────────────────────────────────────────

def deduplicate(df: DataFrame) -> DataFrame:
    print("[CLEAN] Deduplicating rows...")
    before = df.count()

    # Partition by the columns most likely to identify a duplicate record
    dedup_cols = [c for c in [
        "transaction_date", "price_aed", "area_sqft",
        "area_name", "property_type"
    ] if c in df.columns]

    df = df.dropDuplicates(dedup_cols)
    after = df.count()
    print(f"[CLEAN] Removed {before - after:,} duplicates ({before:,} → {after:,})")
    return df


# ─── Step 9: Write Silver ─────────────────────────────────────────────────────

def write_silver(df: DataFrame) -> None:
    print(f"\n[WRITE] Writing Silver layer to: {SILVER_PATH}")

    # Partition by year and month for efficient downstream reads
    partition_cols = [c for c in ["transaction_year", "transaction_month"]
                      if c in df.columns]

    writer = df.write.mode("overwrite").format("parquet")

    if partition_cols:
        writer = writer.partitionBy(*partition_cols)

    writer.save(SILVER_PATH)
    print(f"[WRITE] Silver layer written successfully")


# ─── Summary stats ────────────────────────────────────────────────────────────

def print_summary(df: DataFrame) -> None:
    print("\n" + "=" * 60)
    print("SILVER LAYER SUMMARY")
    print("=" * 60)
    print(f"Total rows:    {df.count():,}")
    print(f"Total columns: {len(df.columns)}")
    print(f"Schema:")
    df.printSchema()

    if "property_type" in df.columns:
        print("\nTop property types:")
        df.groupBy("property_type").count().orderBy(F.desc("count")).show(8, truncate=False)

    if "price_bucket" in df.columns:
        print("\nPrice distribution:")
        df.groupBy("price_bucket").count().orderBy("price_bucket").show(truncate=False)

    if "transaction_year" in df.columns:
        print("\nTransactions by year:")
        df.groupBy("transaction_year").count().orderBy("transaction_year").show(truncate=False)

    if "price_per_sqft" in df.columns and "area_name" in df.columns:
        print("\nAvg price/sqft by area (top 10):")
        (
            df.groupBy("area_name")
              .agg(F.round(F.avg("price_per_sqft"), 0).alias("avg_price_per_sqft"),
                   F.count("*").alias("num_transactions"))
              .filter(F.col("num_transactions") >= 10)
              .orderBy(F.desc("avg_price_per_sqft"))
              .show(10, truncate=False)
        )


# ─── Main ─────────────────────────────────────────────────────────────────────

def main():
    print("=" * 60)
    print("Phase 2: Bronze → Silver Transformation")
    print("=" * 60)

    spark = build_spark()

    try:
        df = read_bronze(spark)
        df = standardise_columns(df)
        df = cast_types(df)
        df = drop_invalid_rows(df)
        df = remove_outliers(df)
        df = normalise_text(df)
        df = deduplicate(df)
        df = enrich(df)

        # Cache before summary + write (avoids double computation)
        df.cache()

        print_summary(df)
        write_silver(df)

        print("\n[DONE] Phase 2 complete.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
