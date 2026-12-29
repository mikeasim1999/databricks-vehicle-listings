# Vehicle Listings — Lakehouse Pipeline

An end-to-end data engineering pipeline that ingests daily vehicle listings for a 250-mile radius from the Denver area, transforms them through a medallion lakehouse architecture in Databricks, and surfaces analytics-ready data in a two-page Power BI report — a market analysis dashboard and a VIN-level drill-through page.

![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat&logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-003366?style=flat&logo=delta&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)
![Spark SQL](https://img.shields.io/badge/Spark_SQL-E25A1C?style=flat&logo=apachespark&logoColor=white)
![DAX](https://img.shields.io/badge/DAX-118AB2?style=flat&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=flat&logo=powerbi&logoColor=black)

## Overview

Built as a learning project on listings from a third-party site. The ingestion code and data aren't included because I don't have rights to publish them. This repo covers the transformation, data quality and reporting layers.

### Key Features

- **Medallion Architecture** — Bronze → Silver → Gold layering with Delta Lake and Unity Catalog
- **Universal PySpark Runner** — A container + engine pattern where thin config notebooks define tables, keys, and parameters, then invoke a shared 800+ line runner engine via `%run`. The runner handles SQL loading, watermark tracking, staged parallel execution, data quality checks, ETL logging, liquid clustering, and schema evolution — all without duplicating logic across workloads
- **Incremental & Full Load** — Parameterized notebooks support both modes; a SQL delimiter pattern (`-- << INCREMENTAL >> --`) keeps full and incremental logic in a single file
- **Delta Lake MERGE** — Upsert logic with `.withSchemaEvolution()` for deduplication at every layer
- **Liquid Clustering** — Configurable `CLUSTER BY` enforcement with automatic drift detection and correction
- **Staged Parallel Execution** — `ThreadPoolExecutor` processes independent tables concurrently, with dependency stages ensuring tables with cross-references run in the correct order
- **Data Quality Framework** — Auto-generated PK NOT-NULL and UNIQUE rules from the keys config, plus metadata-driven custom rules with a SQL guard that validates every expression is read-only before execution. CRITICAL failures halt the pipeline; WARNING failures are logged
- **Watermark Tracking** — Automatic high-water-mark calculation and persistence for incremental loads, with safe fallback to full load when no watermark exists
- **100+ Derived Columns** — Complex parsing of nested JSON arrays (price history, ownership, service records, accident history) and derived metrics (days on market, value variance, dealer brand classification)
- **ETL Logging** — Every table write logs to an `etl_run_log` Delta table with row counts, read/write durations, and operation metrics (inserted, updated, deleted, copied)
- **Delta Lake Maintenance** — Scheduled VACUUM job with per-schema storage tracking and email notifications

## Architecture

```
  Third-Party API ──▶ Bronze (raw) ──▶ Silver (cleaned) ──▶ Gold (analytics) ──▶ Power BI
                       MERGE /          SQL transforms       Dedup / Agg           DAX
                       OVERWRITE        100+ columns         4 tables              measures
```

### Universal Runner Pattern

The Silver and Gold ETL notebooks follow a **container + engine** architecture:

```
┌─────────────────────────────────────┐     ┌─────────────────────────────────┐
│  Container (config notebook)        │     │  Engine (pyspark_runner.py)      │
│                                     │     │                                 │
│  tables = [...]                     │     │  load_sql_queries()             │
│  keys   = {...}                     │     │  build_stages()                 │
│  SOURCE_SCHEMA / TARGET_SCHEMA      │──▶  │  execute_query_and_write()      │
│  QUERY_PATH / DATA_SOURCE           │     │  run_data_quality_checks()      │
│                                     │     │  update_watermarks()            │
│  %run ../pyspark_runner             │     │  ensure_clustering()            │
└─────────────────────────────────────┘     │  log_run() + summary            │
                                            └─────────────────────────────────┘
```

Each workload notebook is a ~50-line config file. The runner engine reads the config, loads SQL files from the specified path, resolves dependencies into execution stages, and processes each table — reading source data, applying DQ checks, writing via MERGE or OVERWRITE, updating watermarks, enforcing clustering, and logging results. No ETL logic is duplicated between Silver and Gold.

### Databricks Job
![Job Pipeline](screenshots/job_pipeline.png)

The three ETL notebooks run as sequential tasks in a single Databricks Job, pulling from the `main` branch via Git provider.

See [docs/architecture.md](docs/architecture.md) for the full architecture breakdown, layer details, and incremental strategy.

## Project Structure

```
databricks-spark-vehicle-listings/
├── notebooks/
│   ├── pyspark_runner.py # Universal ETL engine (800+ lines)
│   ├── bronze_to_silver.py # Silver config: tables, keys → %run pyspark_runner
│   └── silver_to_gold.py # Gold config: tables, keys → %run pyspark_runner
├── queries/
│   ├── silver/
│   │   └── denver_vehicle_listings.sql # Silver transformation (CTEs, 100+ columns)
│   └── gold/
│       ├── daily_listings.sql # Full listing history
│       ├── dealers.sql # Dealer dimension (dedup)
│       ├── vehicles.sql # Vehicle dimension (dedup)
│       └── vehicle_listings.sql # VIN-level vehicle lifecycle
├── reports/
│   ├── measures.dax # All 33 DAX measures from the semantic model
│
├── docs/
│   ├── architecture.md # Medallion architecture & layer details
│   └── design_decisions.md # Technical choices & tradeoffs
│
├── screenshots
|
└── README.md
```

> **Note:** The `pyspark_runner.py` engine is shared between Silver and Gold workloads via `%run`.

## Tech Stack

| Layer             | Technology                                 |
|-------------------|--------------------------------------------|
| **Ingestion**     | Python (`requests`, `pandas`)              |
| **Processing**    | PySpark, Spark SQL                         |
| **ETL Engine**    | `pyspark_runner.py` (container + engine)   |
| **Storage**       | Delta Lake (Unity Catalog)                 |
| **Orchestration** | Databricks Jobs (parameterized notebooks)  |
| **Visualization** | Power BI (DAX, HTML Content Secure)        |
| **Version Control** | Databricks Repos (Git integration)       |

## How It Works

### 1. Bronze — Raw Ingestion (`bronze_load.py`)
Fetches paginated JSON from the vehicle listings API, flattens nested structures with `pd.json_normalize`, assigns a composite `unique_id`, and writes to the bronze Delta table via `MERGE` or full `OVERWRITE`.

### 2. Silver — Transformation (`bronze_to_silver.py` → `pyspark_runner.py`)
The Silver notebook is a thin config file that defines the table list, primary keys, source/target schemas, and the path to the SQL queries folder. It then invokes the universal runner via `%run ../pyspark_runner`.

The runner loads `queries/silver/denver_vehicle_listings.sql`, which applies:
- Type casting and null handling across all columns
- Group-level fill for missing dealer ratings and MPG values
- Composite `vehicle_id` generation from vehicle attributes
- Complex array parsing for price, owner, service, and accident histories
- Dealer brand classification via pattern matching on dealer name
- Derived metrics: `days_on_market`, `value_variance`, `value_variance_groups`

The runner then validates data quality (auto-generated PK checks + custom rules), writes via Delta Lake MERGE with schema evolution, calculates and persists the watermark for the next incremental run, and logs the results.

### 3. Gold — Analytics-Ready (`silver_to_gold.py` → `pyspark_runner.py`)
The Gold notebook follows the same container pattern — it defines four tables with their keys, points to `queries/gold/`, and invokes the same runner engine. The runner processes each table through the same pipeline (SQL load → DQ checks → write → watermark → log), producing:

- **`daily_listings`** — Every listing snapshot per retrieval date
- **`dealers`** — One row per dealer (latest record wins via `ROW_NUMBER`)
- **`vehicles`** — One row per vehicle (latest record wins via `QUALIFY`)
- **`vehicle_listings`** — VIN-level fact table tracking vehicle lifecycle (listing periods, price changes, total days on market), resolving VIN-to-vehicle_id many-to-many relationships by selecting the most recent vehicle_id per VIN

### 4. Power BI Report (`reports/measures.dax`)
Gold tables feed a star schema in Power BI with `Daily Listings` and `Vehicle Listings` as fact tables, `Dealers` and `Vehicles` as dimensions, and a `Date` table for time intelligence. Gold views alias columns from `snake_case` to `Proper Case` — a presentation layer that keeps engineering conventions in Delta and business-friendly naming in Power BI.

The semantic model has 8 tables and 33 DAX measures. The report is built around two design principles: DAX-driven HTML visuals that render entirely from measure expressions, and period-over-period comparisons that dynamically adjust based on the selected timeframe.

**Page 1 — Denver Vehicle Buyer Report:** A market analysis dashboard with an HTML Content Secure KPI card (5 metrics with dual SVG sparklines and growth arrows), a body-type scatter plot, and a Make/Model/Trim matrix with inline sparklines. The `Timeframe Selection` table provides MTD, QTD, YTD, and Rolling 12 Months filtering with bidirectional cross-filtering on the Date table.

**Page 2 — Current Listings (Drill-Through):** A VIN-level drill-through page for a selected Make/Model with KPI cards, "All Listings" benchmarks, and a detail table with conditional formatting — three DAX measures use `ALLSELECTED` to compare each row's price, mileage, and days on market against the filtered benchmark on a 5-tier color scale.

See the [Power BI Report](#power-bi-report) section below for screenshots and details.

## Parameters

The pipeline is driven by three Databricks widget parameters:

| Parameter             | Type    | Description                                           |
|-----------------------|---------|-------------------------------------------------------|
| `initLoad`            | `true/false` | `true` = full overwrite; `false` = incremental   |
| `incrementalInterval` | integer | Days to look back for incremental loads               |
| `run_id`              | string  | Unique run identifier for ETL logging                 |

## Power BI Report

### Page 1: Denver Vehicle Buyer Report
![Main Page](screenshots/main_page.png)

The main dashboard is built for a buyer-first perspective with five core KPIs, trend analysis, and drill-down capabilities.

#### Report Highlights
- **KPI Card (HTML Content Secure)** — Five metrics (Median List Price, Number of Listings, Avg Days on Market, Price Reduction %, Reduction Rate) rendered as a single DAX-driven HTML card. Each metric includes dual SVG sparklines (solid blue for the current period, dotted gray for the prior period) and period-over-period growth arrows (▲/▼) with buyer-perspective conditional formatting. The entire card — layout, styling, sparkline paths, and growth calculations — is built in two DAX measures (body + CSS), with no external assets
- **Body Type Market Behavior** — Scatter plot showing how vehicle body types compare on price vs. days on market, with bubble size driven by listing count
- **Make/Model/Trim Matrix (HTML Content Secure)** — Expandable hierarchy table with inline sparklines for listings, median price, and average days on market, built entirely in DAX with time-bucket aggregation for consistent sparkline density
- **Dynamic Timeframe** — MTD, QTD, YTD, and Rolling 12 Months selections via a `Timeframe Selection` table with bidirectional filtering on the Date table. Period-over-period growth compares the current to-date period against the equivalent span of the prior period (e.g., MTD through the 23rd vs. the prior month through the 23rd). A Report Subtitle dynamically displays the selected timeframe and date range
- **Slicer Panel** — Vehicle Year and Mileage range slicers in a collapsible right panel, with metric definitions below

### Drill-Through Navigation
![Drill Through Navigation](screenshots/drill_through_navigation.png)

Right-clicking any row in the Make/Model/Trim matrix reveals the drill-through option, navigating to the Current Listings page filtered to that selection.

### Page 2: Current Listings (Drill-Through)
![Current Listings Drill-Through](screenshots/drill_through_page.png)

A drill-through page that shows VIN-level detail for a selected Make/Model combination. Features KPI cards (Number of Vins, Median Last Listing Price, Median Last Listing Mileage, Average Days on Market) with "All Listings" benchmarks, a detail table with conditional formatting (5-tier color scale comparing each row's price, mileage, and days on market to filtered benchmarks via `ALLSELECTED`), and spec slicers for Displacement, Drive Type, and Transmission.

### Data Model
![Data Model](screenshots/data_model.png)

The semantic model follows a star schema with `Daily Listings` and `Vehicle Listings` as fact tables, `Dealers` and `Vehicles` as dimension tables, and a `Date` table for time intelligence. The `_Measures` table holds all 33 DAX measures, `Timeframe Selection` drives dynamic period filtering with bidirectional cross-filtering on the Date table, and `Last Refresh Datetime` tracks the latest data refresh.

## Pipeline in Action

### ETL Run Log
![ETL Run Log](screenshots/etl_run_log_sample.png)

Every pipeline run writes to the `etl_run_log` Delta table — run ID, timestamps, row counts, duration, and status. The log above shows daily incremental merges completing in ~30 seconds.

The silver table after transformation — composite keys (`transaction_listing_id`, `listing_id`, `vehicle_id`, `dealer_id`), tracking fields (`first_seen`, `retrieval_date`), and derived columns like `current_list_price_date`.

### Data Quality Checks
![Data Quality Checks](screenshots/data_quality_checks_output.png)

Metadata-driven validation runs before every write. CRITICAL failures block the write for the specific query while others continue; WARNING failures are logged and allowed to continue.
