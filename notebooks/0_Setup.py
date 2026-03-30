# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Notebook 0: Setup — Drop Everything & Start Fresh
# MAGIC This notebook clears all existing tables and resets the environment. Run this FIRST.

# COMMAND ----------

# Drop all existing tables to avoid schema mismatch errors
spark.sql("USE CATALOG semiconductor_yp")
spark.sql("USE SCHEMA default")

tables_to_drop = [
    "bronze_silicon_test_data",
    "silver_silicon_test_data",
    "gold_yield_by_lot",
    "gold_yield_by_wafer",
    "gold_failure_trend",
    "gold_test_type_summary",
    "gold_bin_distribution",
    "silicon_test_data_messy",
    "silicon_test_data",
]

for table in tables_to_drop:
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    print(f"Dropped: {table}")

# Verify clean state
spark.sql("SHOW TABLES").show(truncate=False)
print("\nClean slate - ready to build!")
