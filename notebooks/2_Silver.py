# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Notebook 2: Silver Layer — Clean, Validate, Transform
# MAGIC The Silver layer is the single source of truth. Here we fix every data quality issue
# MAGIC found in Bronze: nulls, UNKNOWN values, type mismatches, and duplicates.

# COMMAND ----------

# Cell 1: All Silver transformations

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

spark.sql("USE CATALOG semiconductor_yp")
spark.sql("USE SCHEMA default")

# Read raw Bronze data
df_bronze = spark.table("bronze_silicon_test_data")
print(f"Bronze input count: {df_bronze.count()}")

# --- TRANSFORMATION 1: Type Casting ---
df_typed = (
    df_bronze
    .withColumn("voltage", F.col("voltage").cast(DoubleType()))
    .withColumn("current", F.col("current").cast(DoubleType()))
    .withColumn("test_time", F.to_timestamp("test_time", "yyyy-MM-dd HH:mm:ss"))
    .withColumn("lot_id", F.col("lot_id").cast(IntegerType()))
    .withColumn("wafer_id", F.col("wafer_id").cast(IntegerType()))
    .withColumn("die_id", F.col("die_id").cast(IntegerType()))
    .withColumn("bin", F.col("bin").cast(IntegerType()))
)

# --- TRANSFORMATION 2: Standardize pass_fail ---
# UNKNOWN -> NULL (we don't guess PASS/FAIL)
df_standardized = (
    df_typed
    .withColumn("pass_fail",
        F.when(F.upper(F.col('pass_fail')).isin('PASS', 'FAIL'), F.upper(F.col('pass_fail')))
        .otherwise(None)
    )
)

# --- TRANSFORMATION 3: Filter out records with missing critical fields ---
df_filtered = (
    df_standardized
    .filter(F.col("voltage").isNotNull())
    .filter(F.col("current").isNotNull())
)

# --- TRANSFORMATION 4: Deduplicate ---
# Same die tested multiple times? Keep the LATEST test result.
window_dedup = Window.partitionBy('lot_id', 'wafer_id', 'die_id', 'test_type').orderBy(F.col('test_time').desc())

df_deduped = (
    df_filtered
    .withColumn("row_num", F.row_number().over(window_dedup))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# --- TRANSFORMATION 5: Add Silver metadata ---
df_silver = (
    df_deduped
    .withColumn("cleaned_at", F.current_timestamp())
    .drop("ingested_at", "ingestion_date")
)

print(f"Silver output count: {df_silver.count()}")

# COMMAND ----------

# Cell 2: Write Silver table

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("semiconductor_yp.default.silver_silicon_test_data")

print(f"Silver table count: {spark.table('semiconductor_yp.default.silver_silicon_test_data').count()}")

# COMMAND ----------

# Cell 3: Silver Data Quality Validation

df_s = spark.table("silver_silicon_test_data")

# Validation 1: Zero nulls in critical columns
critical_cols = ['lot_id', 'wafer_id', 'die_id', 'voltage', 'current', 'test_type']
print('--- Critical Column Null Check ---')
all_passed = True
for col_name in critical_cols:
    null_count = df_s.filter(F.col(col_name).isNull()).count()
    status = "PASS" if null_count == 0 else "FAIL"
    print(f"  {col_name}: {null_count} nulls [{status}]")
    if status == "FAIL": all_passed = False

# Validation 2: No UNKNOWN in pass_fail
unknown = df_s.filter(F.col("pass_fail") == "UNKNOWN").count()
unknown_status = "PASS" if unknown == 0 else "FAIL"
print(f"\n  UNKNOWN in pass_fail: {unknown} [{unknown_status}]")

# Validation 3: Voltage in valid semiconductor range (0.5V - 2.0V)
out_of_range = df_s.filter((F.col("voltage") < 0.5) | (F.col("voltage") > 2.0)).count()
range_status = "PASS" if out_of_range == 0 else "WARN"
print(f"  Voltage out of range: {out_of_range} [{range_status}]")

# Validation 4: No duplicates
dup_check = df_s.groupBy("lot_id", "wafer_id", "die_id", "test_type").count().filter(F.col("count") > 1)
dup_count = dup_check.count()
dup_status = "PASS" if dup_count == 0 else "FAIL"
print(f"  Duplicate test records: {dup_count} [{dup_status}]")

# Summary
result = "ALL PASSED" if all_passed and unknown == 0 else "ISSUES FOUND"
print(f"\n  === SILVER VALIDATION: {result} ===")
