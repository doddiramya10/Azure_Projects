# Medallion Architecture

This document explains the Bronze, Silver, and Gold architecture used in the Microsoft Fabric Retail Optimization project.

## Architecture Overview

The project follows a medallion architecture in Microsoft Fabric:

```text
Walmart CSV source files
        ↓
OneLake Files area
        ↓
Bronze Delta tables
        ↓
Silver cleaned and enriched tables
        ↓
Gold dimensional model
        ↓
Fabric semantic model
        ↓
Power BI dashboard
```

The architecture separates raw ingestion, data-quality processing, business modelling, and reporting into distinct layers.

## Why Use a Medallion Architecture?

The medallion pattern provides clear separation between different stages of data processing.

It helps with:

- preserving source data
- tracing transformations
- validating data quality
- reducing repeated cleaning logic
- creating reusable analytics datasets
- simplifying troubleshooting
- supporting downstream SQL and Power BI workloads

Each layer has a different responsibility.

```text
Bronze = preserve and parse
Silver = clean, validate, and enrich
Gold = model for business analytics
```

## Source Layer

The project starts with three Walmart CSV files:

```text
train.csv
stores.csv
features.csv
```

These files are uploaded into the Lakehouse Files area:

```text
lh_retail_optimization
└── Files
    ├── train.csv
    ├── stores.csv
    └── features.csv
```

The files are stored in OneLake through the Fabric Lakehouse.

The original source files remain unchanged.

## Bronze Layer

### Purpose

The Bronze layer creates structured Delta tables from the original CSV files while preserving the source business values.

Bronze performs minimal processing.

### Bronze Tables

```text
bronze.sales
bronze.stores
bronze.features
```

### Bronze Processing

The Bronze notebook:

```text
nb_bronze_ingestion
```

performs the following tasks:

- reads the CSV files from the Lakehouse Files area
- identifies the first row as the header
- interprets source data types
- treats `NA` values as nulls in `features.csv`
- adds ingestion metadata
- writes the results as Delta tables

### Technical Metadata

The Bronze tables include:

```text
_ingested_at
_source_file
```

These fields identify:

- when the data was processed
- which source file produced the record

### Bronze Validation Counts

| Table | Row count |
|---|---:|
| `bronze.sales` | 421,570 |
| `bronze.stores` | 45 |
| `bronze.features` | 8,190 |

### Bronze Design Decisions

The source files are not edited.

For example, the source text:

```text
NA
```

is interpreted as:

```text
NULL
```

inside the Spark DataFrame.

This is a parsing rule rather than a business transformation.

No markdown values are replaced with zero.

Negative weekly sales are retained.

## Silver Layer

### Purpose

The Silver layer improves consistency, validates business keys, and combines related datasets.

The Silver layer is where actual cleaning and enrichment begin.

### Silver Tables

```text
silver.sales
silver.stores
silver.features
silver.retail_sales
```

### Silver Processing

The Silver notebook:

```text
nb_silver_transformations
```

performs the following tasks:

- reads the Bronze Delta tables
- standardizes column names
- trims and standardizes store types
- validates business-key uniqueness
- joins sales to store information
- joins sales to weekly feature information
- checks for unmatched records
- writes cleaned Delta tables

### Column Standardization

Examples include:

```text
Store         → store_id
Dept          → department_id
Date          → sales_date
Weekly_Sales  → weekly_sales
IsHoliday     → is_holiday
Type          → store_type
Size          → store_size
```

### Business Keys

The following business keys are validated:

| Table | Business key |
|---|---|
| Sales | `Store + Dept + Date` |
| Stores | `Store` |
| Features | `Store + Date` |

Validation results:

```text
Duplicate sales keys: 0
Duplicate store keys: 0
Duplicate feature keys: 0
```

### Enriched Silver Dataset

The table:

```text
silver.retail_sales
```

combines:

- weekly sales
- store attributes
- temperature
- fuel price
- markdown values
- CPI
- unemployment

Its grain remains:

> One row per store, department, and week.

### Join Validation

The following checks were performed:

```text
Silver sales rows: 421570
Enriched silver rows: 421570
Missing store matches: 0
Missing feature matches: 0
```

This confirms that:

- no sales rows were lost
- no sales rows were duplicated
- every sale matched a valid store
- every sale matched weekly feature data

### Silver Validation Counts

| Table | Row count |
|---|---:|
| `silver.sales` | 421,570 |
| `silver.stores` | 45 |
| `silver.features` | 8,190 |
| `silver.retail_sales` | 421,570 |

## Gold Layer

### Purpose

The Gold layer transforms the enriched Silver data into an analytics-ready dimensional model.

It is designed for:

- SQL analysis
- semantic modelling
- DAX calculations
- Power BI reporting

### Gold Tables

```text
gold.dim_store
gold.dim_department
gold.dim_date
gold.fact_weekly_sales
```

### Gold Notebook

The Gold model is created by:

```text
nb_gold_model
```

### Fact Table Grain

The grain of:

```text
gold.fact_weekly_sales
```

is:

> One row per store, department, and week.

This grain is preserved from the original sales dataset.

### Store Dimension

```text
gold.dim_store
```

contains:

- store identifier
- store type
- store size

Grain:

> One row per store.

Validated row count:

```text
45
```

### Department Dimension

```text
gold.dim_department
```

contains the distinct department identifiers represented in the sales data.

Grain:

> One row per department.

Validated row count:

```text
81
```

The department identifiers range up to 99, but only 81 distinct department values appear in the dataset.

### Date Dimension

```text
gold.dim_date
```

contains one record for each distinct weekly date.

It includes:

- date
- holiday flag
- year
- quarter
- month
- month name
- week of year
- day of month
- day of week

Validated row count:

```text
143
```

### Weekly Sales Fact Table

```text
gold.fact_weekly_sales
```

contains:

- store key
- department key
- date key
- weekly sales
- temperature
- fuel price
- markdown values
- CPI
- unemployment

Validated row count:

```text
421,570
```

### Gold Validation Counts

| Table | Row count |
|---|---:|
| `gold.dim_store` | 45 |
| `gold.dim_department` | 81 |
| `gold.dim_date` | 143 |
| `gold.fact_weekly_sales` | 421,570 |

## Star Schema

The Gold tables form a star schema:

```text
                 dim_date
                    |
                    |
dim_store ── fact_weekly_sales ── dim_department
```

Relationships:

```text
dim_store[store_id]
    1 ───── * fact_weekly_sales[store_id]

dim_department[department_id]
    1 ───── * fact_weekly_sales[department_id]

dim_date[date]
    1 ───── * fact_weekly_sales[date]
```

All relationships use:

- one-to-many cardinality
- active relationships
- single-direction filtering
- dimension-to-fact filtering

## Semantic and Reporting Layer

The Fabric semantic model is:

```text
sm_retail_optimization
```

It contains only the Gold tables.

The report is:

```text
rpt_retail_optimization_dashboard
```

The report includes:

- Total Sales
- Average Weekly Sales
- Distinct Stores
- Distinct Departments
- Weekly Sales Trend
- Total Sales by Store Type
- Top 10 Departments by Sales
- Year slicer
- Store Type slicer
- Department slicer

## Pipeline Orchestration

The three processing stages are orchestrated by:

```text
pl_retail_optimization
```

Execution sequence:

```text
Run_Bronze_Ingestion
        ↓ On success
Run_Silver_Transformations
        ↓ On success
Run_Gold_Model
```

Each activity runs a Fabric notebook.

The pipeline uses:

- workspace identity authentication
- success dependencies
- shared session tagging
- high-concurrency Spark session reuse

## Data Flow Summary

```text
train.csv
stores.csv
features.csv
        ↓
nb_bronze_ingestion
        ↓
bronze.sales
bronze.stores
bronze.features
        ↓
nb_silver_transformations
        ↓
silver.sales
silver.stores
silver.features
silver.retail_sales
        ↓
nb_gold_model
        ↓
gold.dim_store
gold.dim_department
gold.dim_date
gold.fact_weekly_sales
        ↓
sm_retail_optimization
        ↓
rpt_retail_optimization_dashboard
```

## Data Quality Principles

The project follows these principles:

- source files remain unchanged
- required keys are validated
- duplicate business keys are rejected or investigated
- nulls are not replaced without a business rule
- negative sales are preserved
- joins must not multiply fact rows
- joins must not lose fact rows
- dimension relationships must be complete
- persisted row counts are checked after processing

## Operational Considerations

### Temporary and Persistent Data

Spark DataFrames are temporary and exist only during an active Spark session.

Delta tables are persistent and remain stored in OneLake after the Spark session stops.

```text
Spark DataFrame = temporary
Delta table = persistent
```

### Spark Capacity

Unused notebook sessions should be stopped because they may continue consuming available Fabric trial capacity.

Multiple active Spark sessions can cause:

```text
TooManyRequestsForCapacity
HTTP 430
```

### Overwrite Mode

The project currently writes tables using:

```text
mode("overwrite")
```

This makes repeated full pipeline runs idempotent for the current static source files.

A production implementation with changing source data would normally introduce:

- incremental ingestion
- append processing
- merge operations
- watermark tracking
- pipeline parameters
- partitioning strategies

## Final Outcome

The medallion architecture provides a traceable path from raw CSV files to a Power BI dashboard.

Each layer has a clear responsibility:

```text
Bronze
Preserve, parse, and store source data

Silver
Clean, validate, standardize, and enrich

Gold
Model data for analytics and reporting
```

This architecture makes the project easier to understand, test, troubleshoot, and reproduce.