# 🚖 Ride-Hailing Data Pipeline: PySpark + Delta Lake + dbt on Databricks

An end-to-end **medallion architecture (Bronze → Silver → Gold)** data pipeline for a ride-hailing platform. **PySpark** handles streaming ingestion and data cleansing on **Databricks / Delta Lake**, while **dbt** handles incremental modelling, **SCD Type 2** dimensions and gold-layer analytics.

---

## 📌 Table of Contents
- [Overview](#-overview)
- [Architecture](#-architecture)
- [Tech Stack](#-tech-stack)
- [Project Structure](#-project-structure)
- [Data Model](#-data-model)
- [Pipeline Walkthrough](#-pipeline-walkthrough)
  - [1. Bronze Layer](#1-bronze-layer--raw-ingestion-pyspark)
  - [2. Silver Layer](#2-silver-layer--cleansing--upserts-pyspark)
  - [3. dbt Layer](#3-dbt-layer--modelling--scd2-dbt)
- [Setup & Execution](#-setup--execution)
- [Key Concepts Demonstrated](#-key-concepts-demonstrated)
- [Future Improvements](#-future-improvements)

---

## 🔎 Overview

The pipeline ingests raw CSV data for six ride-hailing entities, **customers, drivers, vehicles, locations, payments and trips**, and progressively refines it into analytics-ready tables.

| Layer | Tooling | Purpose |
|-------|---------|---------|
| **Source** | Unity Catalog Volume | Raw CSV files landing zone |
| **Bronze** | PySpark Structured Streaming → Delta | Raw, append-only ingestion with checkpointing |
| **Silver** | PySpark (MERGE) + dbt (incremental) | Deduplicated, cleansed, standardised data |
| **Gold** | dbt snapshots + tables | SCD Type 2 dimensions, fact snapshot and aggregated summaries |

---

## 🏗 Architecture

```mermaid
flowchart LR
    subgraph SRC["📁 Source (UC Volume)"]
        A1[customers.csv]
        A2[drivers.csv]
        A3[vehicles.csv]
        A4[locations.csv]
        A5[payments.csv]
        A6[trips.csv]
    end

    subgraph BRONZE["🥉 Bronze (Delta)"]
        B[Spark Structured Streaming<br/>trigger once + checkpoints<br/>append mode]
    end

    subgraph SILVER["🥈 Silver"]
        S1[PySpark<br/>dedupe + clean + MERGE INTO<br/>customers, drivers, vehicles,<br/>locations, payments]
        S2[dbt incremental model<br/>trips]
    end

    subgraph GOLD["🥇 Gold (dbt)"]
        G1[SCD Type 2 Snapshots<br/>DimCustomers, DimDrivers,<br/>DimVehicles, DimLocations,<br/>DimPayments]
        G2[FactTrips<br/>snapshot]
        G3[gold_daily_trip_summary<br/>table]
    end

    SRC --> B
    B --> S1
    B --> S2
    S1 --> G1
    S2 --> G2
    S2 --> G3
```

**Catalog layout (Unity Catalog):**

```
pyspark_dbt
├── source   →  Volume: source_data/<entity>/        (raw CSVs)
├── bronze   →  Delta tables + Volume: checkpoint/   (raw ingested data)
├── silver   →  Delta tables / dbt incremental model (cleansed data)
└── gold     →  SCD2 dimensions, fact snapshot, daily summary
```

---

## 🧰 Tech Stack

- **Databricks**: compute, notebooks, Unity Catalog (Volumes)
- **Apache Spark / PySpark**: DataFrame API, Window functions, Structured Streaming
- **Delta Lake**: ACID tables, `MERGE INTO` upserts
- **dbt (dbt-databricks)**: incremental models, snapshots (SCD2), sources, Jinja, macros
- **SQL**
- **Git / GitHub**: version control

---

## 📂 Project Structure

```
Pyspark_DBT_Project/
├── Databricks/
│   ├── bronze_ingestion.py          # Streaming ingestion: source CSV → Bronze Delta
│   └── silver_transformation.py     # Cleansing + dedupe + MERGE → Silver Delta
│
├── DBT/
│   ├── dbt_project.yml              # Project config (materializations, schemas)
│   ├── macros/
│   │   └── generate_schema_name.sql # Custom schema naming (use exact schema names)
│   ├── models/
│   │   ├── sources/
│   │   │   └── sources.yml          # Bronze + Silver source definitions
│   │   ├── silver/
│   │   │   └── trips.sql            # Incremental model for trips
│   │   └── gold/
│   │       └── gold_daily_trip_summary.sql  # Daily trip KPIs
│   ├── snapshots/
│   │   ├── SCDs.yml                 # SCD Type 2 dimension snapshots
│   │   └── fact.yml                 # FactTrips snapshot
│   ├── analyses/                    # Scratch / ad-hoc queries
│   ├── seeds/  tests/               # Reserved for future use
│   └── README.md
│
└── .gitignore
```

---

## 🗃 Data Model

**Source entities (6):** `customers`, `drivers`, `vehicles`, `locations`, `payments`, `trips`

**Gold layer**

| Object | Type | Source | Unique Key |
|--------|------|--------|-----------|
| `DimCustomers` | SCD2 snapshot | `silver.customers` | `customer_id` |
| `DimDrivers` | SCD2 snapshot | `silver.drivers` | `driver_id` |
| `DimVehicles` | SCD2 snapshot | `silver.vehicles` | `vehicle_id` |
| `DimLocations` | SCD2 snapshot | `silver.locations` | `location_id` |
| `DimPayments` | SCD2 snapshot | `silver.payments` | `payment_id` |
| `FactTrips` | SCD2 snapshot | `trips` (dbt model) | `trip_id` |
| `gold_daily_trip_summary` | Table | `trips` (dbt model) | `trip_date` |

---

## 🔄 Pipeline Walkthrough

### 1. Bronze Layer: Raw Ingestion (PySpark)
📄 `Databricks/bronze_ingestion.py`

- Loops over all six entities and reads CSVs from `/Volumes/pyspark_dbt/source/source_data/<entity>/`.
- **Schema inference:** a one-time batch read infers the schema, which is then passed to `readStream` so streaming runs with an explicit schema.
- Writes to Delta tables `pyspark_dbt.bronze.<entity>` using:
  - `outputMode("append")`
  - a **checkpoint location** per entity (`/Volumes/pyspark_dbt/bronze/checkpoint/<entity>`)
  - `trigger(once=True)` for incremental, batch-style streaming that processes only new files on each run.

### 2. Silver Layer: Cleansing & Upserts (PySpark)
📄 `Databricks/silver_transformation.py`

A reusable helper, `load_to_silver(df, table_name, key_col, cdc_col)`, standardises how every entity is loaded:

1. **Deduplicate:** `row_number()` over a window partitioned by the key and ordered by `last_updated_timestamp DESC`, keeping the latest record per key.
2. **Audit:** adds a `process_timestamp` column.
3. **Initial load:** creates the Silver Delta table if it doesn't already exist.
4. **Upsert:** `MERGE INTO` updates matching rows only when the incoming record is as new or newer (`src.cdc_col >= trg.cdc_col`) and inserts new keys.

**Entity-specific transformations**

| Entity | Transformations |
|--------|-----------------|
| **Customers** | Extract email `domain`, strip non-numeric chars from `phone_number`, build `full_name`, trim `city`, cast `signup_date` to date |
| **Drivers** | Clean `phone_number`, build `full_name`, trim `city` |
| **Locations** | Trim `city` / `state`, uppercase `country` |
| **Payments** | Trim method/status, cast `transaction_time`, derive `online_payment_status` (card + success/pending/failed → `online-*`, otherwise `offline`), filter out negative amounts |
| **Vehicles** | Uppercase + trim `license_plate`, trim `vehicle_type`, uppercase `make` |

> **Note:** `trips` is handled in the dbt layer (below). The PySpark trips transformation block is kept commented out in the notebook.

### 3. dbt Layer: Modelling & SCD2 (dbt)
📁 `DBT/`

**Sources**: `sources.yml` registers `bronze.trips` and the Silver tables (`customers`, `locations`, `drivers`, `vehicles`, `payments`) as dbt sources.

**Silver trips: incremental model** (`models/silver/trips.sql`)
- `materialized='incremental'`, `unique_key='trip_id'`.
- Column list driven by a **Jinja loop**.
- On incremental runs, loads only rows where `last_updated_timestamp` is greater than the current max in the target table.

**SCD Type 2 snapshots** (`snapshots/SCDs.yml`, `snapshots/fact.yml`)
- `strategy: timestamp` on `last_updated_timestamp`.
- Tracks history with `dbt_valid_from` / `dbt_valid_to`; current rows use `dbt_valid_to_current = 9999-12-31`.
- Output goes to the `gold` schema in the `pyspark_dbt` catalog.

**Gold summary** (`models/gold/gold_daily_trip_summary.sql`)
- Daily aggregation of `total_trips`, `total_revenue` and `avg_fare`, materialised as a table.

**Custom macro** (`macros/generate_schema_name.sql`)
- Overrides dbt's default behaviour so models land in the exact schema names (`silver`, `gold`) instead of `<target_schema>_<custom_schema>`.

---

## ⚙️ Setup & Execution

### Prerequisites
- A Databricks workspace with **Unity Catalog** enabled
- Python 3.9+ and `dbt-databricks` installed locally
- A catalog named `pyspark_dbt` with the schemas / volumes below

### 1. Clone the repo
```bash
git clone https://github.com/dataenginewitharyan/pyspark_dbt_project.git
cd pyspark_dbt_project
```

### 2. Prepare Unity Catalog objects
```sql
CREATE CATALOG IF NOT EXISTS pyspark_dbt;
CREATE SCHEMA  IF NOT EXISTS pyspark_dbt.source;
CREATE SCHEMA  IF NOT EXISTS pyspark_dbt.bronze;
CREATE SCHEMA  IF NOT EXISTS pyspark_dbt.silver;
CREATE SCHEMA  IF NOT EXISTS pyspark_dbt.gold;

CREATE VOLUME  IF NOT EXISTS pyspark_dbt.source.source_data;
CREATE VOLUME  IF NOT EXISTS pyspark_dbt.bronze.checkpoint;
```
Upload the raw CSVs into `source_data/<entity>/` (`customers`, `trips`, `locations`, `payments`, `vehicles`, `drivers`).

### 3. Run the PySpark notebooks (in Databricks)
1. `Databricks/bronze_ingestion.py` → loads Bronze Delta tables
2. `Databricks/silver_transformation.py` → builds Silver tables

### 4. Configure dbt
Add a `default` profile (as referenced in `dbt_project.yml`) to `~/.dbt/profiles.yml`:
```yaml
default:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: pyspark_dbt
      schema: silver
      host: <your-workspace-host>
      http_path: <your-sql-warehouse-http-path>
      token: <your-personal-access-token>
```

### 5. Run dbt
```bash
cd DBT
dbt debug          # verify connection
dbt run            # silver trips (incremental) + gold daily summary
dbt snapshot       # SCD2 dimensions + FactTrips
```

---

## 💡 Key Concepts Demonstrated

- Medallion (Bronze / Silver / Gold) lakehouse architecture
- Incremental ingestion with Structured Streaming, checkpoints and `trigger(once=True)`
- CDC-style upserts using Delta `MERGE INTO` with latest-record-wins logic
- Reusable, parameterised PySpark transformation patterns
- dbt incremental models, Jinja templating, sources and custom macros
- Slowly Changing Dimensions (Type 2) using dbt snapshots
- Unity Catalog governance (catalog → schema → volume)

---

## 🚀 Future Improvements

- Add **dbt tests** (`unique`, `not_null`, `relationships`) and source freshness checks
- Add **orchestration** (Databricks Workflows / Airflow) to chain Bronze → Silver → dbt
- Add **data quality** checks and alerting
- Move the trips cleansing logic into a consistent layer (PySpark or dbt)
- Add dbt **docs** and lineage graph generation
- Add **CI/CD** (GitHub Actions) for `dbt build` on pull requests

---

## 👤 Author

**Aryan Mirajkar**
GitHub: [@aryan9803](https://github.com/aryan9803)
