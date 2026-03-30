# Semiconductor Yield Analysis Pipeline

An end-to-end ETL pipeline built in **Databricks** that processes 550K+ semiconductor manufacturing test records through a **medallion architecture** (Bronze → Silver → Gold), enabling yield analysis, failure trend detection, and bin distribution insights for data-driven engineering decisions.

## Architecture

```
Tester A (500K records) ──┐
                          ├──→ Bronze (Raw) ──→ Silver (Clean) ──→ Gold (Analytics) ──→ Dashboard
Tester B (50K records)  ──┘
```

| Layer | Purpose | Tables | Key Operations |
|-------|---------|--------|----------------|
| **Bronze** | Raw landing zone | `bronze_silicon_test_data` | Schema enforcement, lineage tagging, ingestion metadata |
| **Silver** | Cleaned single source of truth | `silver_silicon_test_data` | Type casting, null handling, UNKNOWN→NULL, deduplication |
| **Gold** | Business-ready analytics | 5 tables (see below) | Aggregation, yield calculation, trend analysis |

## Gold Layer Tables

| Table | Business Question |
|-------|-------------------|
| `gold_yield_by_lot` | Which manufacturing lots have yield problems? |
| `gold_yield_by_wafer` | Which specific wafers within a lot are failing? |
| `gold_failure_trend` | Are failure rates increasing or decreasing over time? |
| `gold_test_type_summary` | Which test type catches the most failures? |
| `gold_bin_distribution` | What is the speed grade quality distribution per lot? |

## Tech Stack

- **Platform:** Databricks (Community Edition)
- **Processing:** PySpark (Apache Spark)
- **Storage:** Delta Lake
- **Language:** Python, SQL
- **Catalog:** Unity Catalog (`semiconductor_yp.default`)

## Data Quality

Automated validation gates at every pipeline stage:

- **Bronze:** Null audit, value range checks, schema validation, source lineage tracking
- **Silver:** Zero nulls in critical columns, zero UNKNOWN values, zero duplicates, voltage range validation
- **Gold:** Yield percentage range check (0-100%), row count cross-validation against Silver

## Project Structure

```
semiconductor-yield-pipeline/
├── notebooks/
│   ├── 0_Setup.py              # Drop old tables, reset environment
│   ├── 1_Bronze.py             # Data generation + raw ingestion
│   ├── 2_Silver.py             # Cleaning + validation
│   ├── 3_Gold.py               # Analytics tables
│   └── 4_Dashboard_Queries.py  # SQL queries for dashboards
├── data/
│   └── generate_silicon_test_data.ipynb  # Local data generation notebook
├── README.md
└── .gitignore
```

## Data Simulation

The pipeline generates synthetic semiconductor test data modeled after real manufacturing workflows:

- **Tester A:** 500K records with ~2% voltage nulls, ~1% current nulls (healthy tester)
- **Tester B:** 50K records with ~8% voltage nulls, ~5% current nulls, ~3% UNKNOWN results, ~2% missing timestamps (degrading tester)

This simulates realistic data quality variation across multiple test equipment sources.

## How to Run

1. Import notebooks into Databricks workspace
2. Create catalog: `CREATE CATALOG IF NOT EXISTS semiconductor_yp`
3. Run notebooks in order: `0_Setup` → `1_Bronze` → `2_Silver` → `3_Gold` → `4_Dashboard_Queries`
4. Build dashboard from saved SQL queries

## Key Metrics

- **550K+** total records processed
- **7 Delta Lake tables** across 3 medallion layers
- **~92%** average yield across manufacturing lots
- **6 dashboard queries** powering yield analysis visualizations
