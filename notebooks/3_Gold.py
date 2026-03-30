# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Notebook 3: Gold Layer — Analytics-Ready Tables
# MAGIC The Gold layer creates 5 business-ready tables, each answering a specific
# MAGIC manufacturing question. These directly power dashboards.

# COMMAND ----------

# Cell 1: Gold Table 1 - Yield by Lot

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("USE CATALOG semiconductor_yp")
spark.sql("USE SCHEMA default")

df_silver = spark.table("silver_silicon_test_data")

df_yield_lot = (
    df_silver
    .filter(F.col("pass_fail").isNotNull())
    .groupBy("lot_id")
    .agg(
        F.count("*").alias("total_dies_tested"),
        F.sum(F.when(F.col("pass_fail") == "PASS", 1).otherwise(0)).alias("passed_dies"),
        F.sum(F.when(F.col("pass_fail") == "FAIL", 1).otherwise(0)).alias("failed_dies"),
        F.round(F.avg("voltage"), 4).alias("avg_voltage"),
        F.round(F.avg("current"), 6).alias("avg_current"),
        F.countDistinct("wafer_id").alias("wafers_tested"),
    )
    .withColumn(
        "yield_percentage",
        F.round(F.col("passed_dies") / F.col("total_dies_tested") * 100, 2)
    )
    .orderBy("lot_id")
)

df_yield_lot.write.format('delta').mode('overwrite') \
    .saveAsTable('semiconductor_yp.default.gold_yield_by_lot')

display(df_yield_lot)

# COMMAND ----------

# Cell 2: Gold Table 2 - Yield by Wafer

df_yield_wafer = (
    df_silver
    .filter(F.col("pass_fail").isNotNull())
    .groupBy("lot_id", "wafer_id")
    .agg(
        F.count("*").alias("total_dies_tested"),
        F.sum(F.when(F.col("pass_fail") == "PASS", 1).otherwise(0)).alias("passed_dies"),
        F.sum(F.when(F.col("pass_fail") == "FAIL", 1).otherwise(0)).alias("failed_dies"),
        F.round(F.avg("voltage"), 4).alias("avg_voltage"),
        F.round(F.stddev("voltage"), 4).alias("voltage_stddev"),
        F.round(F.avg("current"), 6).alias("avg_current"),
    )
    .withColumn(
        "yield_percentage",
        F.round(F.col("passed_dies") / F.col("total_dies_tested") * 100, 2)
    )
    .orderBy("lot_id", "wafer_id")
)

df_yield_wafer.write.format('delta').mode('overwrite') \
    .saveAsTable('semiconductor_yp.default.gold_yield_by_wafer')

display(df_yield_wafer.limit(10))

# COMMAND ----------

# Cell 3: Gold Table 3 - Failure Trend (daily)

df_failure_trend = (
    df_silver
    .filter(F.col("pass_fail").isNotNull())
    .withColumn("test_date", F.to_date("test_time"))
    .groupBy("test_date")
    .agg(
        F.count("*").alias("total_tests"),
        F.sum(F.when(F.col("pass_fail") == "FAIL", 1).otherwise(0)).alias("failures"),
        F.sum(F.when(F.col("pass_fail") == "PASS", 1).otherwise(0)).alias("passes"),
    )
    .withColumn(
        "failure_rate",
        F.round(F.col("failures") / F.col("total_tests") * 100, 2)
    )
    .orderBy("test_date")
)

df_failure_trend.write.format('delta').mode('overwrite') \
    .saveAsTable('semiconductor_yp.default.gold_failure_trend')

display(df_failure_trend)

# COMMAND ----------

# Cell 4: Gold Table 4 - Test Type Summary

df_test_summary = (
    df_silver
    .filter(F.col("pass_fail").isNotNull())
    .groupBy("test_type")
    .agg(
        F.count("*").alias("total_tests"),
        F.sum(F.when(F.col("pass_fail") == "FAIL", 1).otherwise(0)).alias("failures"),
        F.round(F.avg("voltage"), 4).alias("avg_voltage"),
        F.round(F.avg("current"), 6).alias("avg_current"),
    )
    .withColumn(
        "failure_rate",
        F.round(F.col("failures") / F.col("total_tests") * 100, 2)
    )
    .orderBy("failure_rate", ascending=False)
)

df_test_summary.write.format('delta').mode('overwrite') \
    .saveAsTable('semiconductor_yp.default.gold_test_type_summary')

display(df_test_summary)

# COMMAND ----------

# Cell 5: Gold Table 5 - Bin Distribution by Lot

df_bin_dist = (
    df_silver
    .filter(F.col("pass_fail") == "PASS")
    .groupBy("lot_id", "bin")
    .agg(
        F.count("*").alias("die_count"),
    )
)

window_lot = Window.partitionBy('lot_id')
df_bin_dist = (
    df_bin_dist
    .withColumn("lot_total", F.sum("die_count").over(window_lot))
    .withColumn(
        "bin_percentage",
        F.round(F.col("die_count") / F.col("lot_total") * 100, 2)
    )
    .drop("lot_total")
    .orderBy("lot_id", "bin")
)

df_bin_dist.write.format('delta').mode('overwrite') \
    .saveAsTable('semiconductor_yp.default.gold_bin_distribution')

display(df_bin_dist)

# COMMAND ----------

# Cell 6: Gold Validation

print('=== GOLD LAYER VALIDATION ===')

gold_tables = [
    'gold_yield_by_lot',
    'gold_yield_by_wafer',
    'gold_failure_trend',
    'gold_test_type_summary',
    'gold_bin_distribution',
]

for t in gold_tables:
    count = spark.table(t).count()
    t_status = "PASS" if count > 0 else "FAIL"
    print(f"  {t}: {count} rows [{t_status}]")

# Yield range check
invalid_yield = spark.table("gold_yield_by_lot").filter(
    (F.col("yield_percentage") < 0) | (F.col("yield_percentage") > 100)
).count()
y_status = "PASS" if invalid_yield == 0 else "FAIL"
print(f"\n  Invalid yield values: {invalid_yield} [{y_status}]")

# Cross-check against Silver
silver_count = spark.table("silver_silicon_test_data").filter(F.col("pass_fail").isNotNull()).count()
gold_total = spark.table("gold_yield_by_lot").select(F.sum("total_dies_tested")).collect()[0][0]
match_status = "PASS" if silver_count == gold_total else "WARN"
print(f"  Silver count: {silver_count}, Gold total: {gold_total} [{match_status}]")

print("\n=== ALL GOLD TABLES CREATED SUCCESSFULLY ===")
