# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Notebook 4: Dashboard Queries & Reporting
# MAGIC These queries power the Semiconductor Yield Analysis Dashboard.
# MAGIC Use `display()` to view results, then build a dashboard from SQL Editor.

# COMMAND ----------

spark.sql("USE CATALOG semiconductor_yp")
spark.sql("USE SCHEMA default")

# COMMAND ----------

# Query 1: Lot Yield Overview (Bar Chart)
df_lot_yield = spark.sql("""
SELECT
    lot_id,
    total_dies_tested,
    passed_dies,
    failed_dies,
    yield_percentage,
    CASE
        WHEN yield_percentage >= 95 THEN 'Excellent'
        WHEN yield_percentage >= 90 THEN 'Good'
        WHEN yield_percentage >= 85 THEN 'Warning'
        ELSE 'Critical'
    END AS yield_status
FROM gold_yield_by_lot
ORDER BY yield_percentage DESC
""")
display(df_lot_yield)

# COMMAND ----------

# Query 2: Wafer Yield Heatmap Data
df_wafer_yield = spark.sql("""
SELECT
    lot_id,
    wafer_id,
    yield_percentage,
    total_dies_tested,
    voltage_stddev,
    CASE
        WHEN yield_percentage < 85 THEN 'Critical'
        WHEN yield_percentage < 90 THEN 'Warning'
        ELSE 'Normal'
    END AS alert_level
FROM gold_yield_by_wafer
ORDER BY yield_percentage ASC
""")
display(df_wafer_yield)

# COMMAND ----------

# Query 3: Daily Failure Rate Trend (Line Chart)
df_trend = spark.sql("""
SELECT
    test_date,
    total_tests,
    failures,
    failure_rate,
    AVG(failure_rate) OVER (ORDER BY test_date ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moving_avg_3day
FROM gold_failure_trend
ORDER BY test_date
""")
display(df_trend)

# COMMAND ----------

# Query 4: Test Type Effectiveness
df_test_type = spark.sql("""
SELECT
    test_type,
    total_tests,
    failures,
    failure_rate,
    avg_voltage,
    avg_current
FROM gold_test_type_summary
ORDER BY failure_rate DESC
""")
display(df_test_type)

# COMMAND ----------

# Query 5: Bin Distribution Analysis
df_bins = spark.sql("""
SELECT
    lot_id,
    bin,
    die_count,
    bin_percentage
FROM gold_bin_distribution
ORDER BY lot_id, bin
""")
display(df_bins)

# COMMAND ----------

# Query 6: Executive Summary KPIs
df_kpi = spark.sql("""
SELECT
    COUNT(DISTINCT lot_id) AS total_lots,
    SUM(total_dies_tested) AS total_dies_tested,
    SUM(passed_dies) AS total_passed,
    SUM(failed_dies) AS total_failed,
    ROUND(SUM(passed_dies) * 100.0 / SUM(total_dies_tested), 2) AS overall_yield_pct,
    MIN(yield_percentage) AS worst_lot_yield,
    MAX(yield_percentage) AS best_lot_yield
FROM gold_yield_by_lot
""")
display(df_kpi)
