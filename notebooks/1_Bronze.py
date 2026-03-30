# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Notebook 1: Bronze Layer — Raw Data Ingestion
# MAGIC The Bronze layer lands raw data exactly as-is from source. We add ingestion metadata
# MAGIC but never modify the actual data. This preserves auditability.

# COMMAND ----------

# Cell 1: Generate 500K records from Tester A (mostly clean, small % of issues)

from pyspark.sql import functions as F
from pyspark.sql.types import *
import random

spark.sql("USE CATALOG semiconductor_yp")
spark.sql("USE SCHEMA default")

random.seed(42)

clean_rows = []
test_types = ['DC_TEST', 'AC_TEST', 'FUNC_TEST']
pass_fail_choices = ['PASS'] * 92 + ['FAIL'] * 8  # 92% yield

for i in range(500000):
    # Tester A: mostly clean but ~2% voltage nulls, ~1% current nulls
    voltage = None if random.random() < 0.02 else round(random.gauss(1.2, 0.05), 6)
    current = None if random.random() < 0.01 else round(random.gauss(0.02, 0.005), 6)
    pf = random.choice(pass_fail_choices)
    test_time = f"2026-02-{random.randint(1,28):02d} {random.randint(0,23):02d}:{random.randint(0,59):02d}:00"

    clean_rows.append((
        random.randint(1, 10),
        random.randint(1, 20),
        random.randint(1, 250),
        random.choice(test_types),
        voltage,
        current,
        random.randint(1, 5),
        pf,
        test_time,
    ))

schema_clean = StructType([
    StructField("lot_id", IntegerType()),
    StructField("wafer_id", IntegerType()),
    StructField("die_id", IntegerType()),
    StructField("test_type", StringType()),
    StructField("voltage", DoubleType()),
    StructField("current", DoubleType()),
    StructField("bin", IntegerType()),
    StructField("pass_fail", StringType()),
    StructField("test_time", StringType()),
])

df_clean = spark.createDataFrame(clean_rows, schema_clean)
print(f"Tester A records: {df_clean.count()}")
display(df_clean.limit(5))

# COMMAND ----------

# Cell 2: Generate 50K records from Tester B (worse quality)

messy_rows = []
for i in range(50000):
    # Tester B: ~8% voltage nulls, ~5% current nulls, ~3% UNKNOWN, ~2% null time
    voltage = None if random.random() < 0.08 else round(random.gauss(1.2, 0.08), 6)
    current = None if random.random() < 0.05 else round(random.gauss(0.02, 0.007), 6)
    pf = 'UNKNOWN' if random.random() < 0.03 else random.choice(pass_fail_choices)
    test_time = None if random.random() < 0.02 else f"2026-03-{random.randint(1,28):02d} {random.randint(0,23):02d}:{random.randint(0,59):02d}:00"

    messy_rows.append((
        random.randint(1, 10),
        random.randint(1, 25),
        random.randint(1, 500),
        random.choice(['DC_TEST', 'FUNC_TEST']),
        voltage,
        current,
        random.randint(1, 5),
        pf,
        test_time,
    ))

df_messy = spark.createDataFrame(messy_rows, schema_clean)
print(f"Tester B records: {df_messy.count()}")
display(df_messy.limit(5))

# COMMAND ----------

# Cell 3: Combine both batches, add lineage tags, write Bronze

# Tag each batch with its source for lineage tracking
df_clean_tagged = df_clean.withColumn('data_source', F.lit('tester_A'))
df_messy_tagged = df_messy.withColumn('data_source', F.lit('tester_B'))

# Union both batches
df_combined = df_clean_tagged.unionByName(df_messy_tagged)

# Add ingestion metadata
df_bronze = (
    df_combined
    .withColumn('ingested_at', F.current_timestamp())
    .withColumn('ingestion_date', F.current_date())
)

# Write to Bronze
df_bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("semiconductor_yp.default.bronze_silicon_test_data")

print(f"Bronze total records: {spark.table('bronze_silicon_test_data').count()}")

# COMMAND ----------

# Cell 4: Bronze Data Quality Audit

df_b = spark.table("bronze_silicon_test_data")

# 1. Total record count
print(f"Total Bronze records: {df_b.count()}")
print(f"Records from tester_A: {df_b.filter(F.col('data_source') == 'tester_A').count()}")
print(f"Records from tester_B: {df_b.filter(F.col('data_source') == 'tester_B').count()}")

# 2. Null audit per column
print('\n--- Null Counts ---')
for col_name in ['lot_id', 'wafer_id', 'die_id', 'test_type', 'voltage', 'current', 'bin', 'pass_fail', 'test_time']:
    null_count = df_b.filter(F.col(col_name).isNull()).count()
    print(f"  {col_name}: {null_count} nulls")

# 3. UNKNOWN values in pass_fail
unknown_count = df_b.filter(F.col("pass_fail") == "UNKNOWN").count()
print(f"\nUNKNOWN pass_fail: {unknown_count}")

# 4. Schema validation
print('\n--- Schema ---')
df_b.printSchema()

# 5. Value range checks
print("\n--- Voltage Range ---")
df_b.select(F.min("voltage"), F.max("voltage"), F.avg("voltage")).show()
print("--- Pass/Fail Distribution ---")
df_b.groupBy("pass_fail").count().orderBy("count", ascending=False).show()
