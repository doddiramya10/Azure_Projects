# Retail Optimization Platform using Microsoft Fabric

## Project Overview

This project implements an end-to-end retail analytics platform using Microsoft Fabric and the Walmart Recruiting Store Sales Forecasting dataset.

The solution demonstrates how raw retail data can be ingested, validated, transformed, modelled, orchestrated, and presented through an interactive Power BI dashboard.

The project follows a medallion architecture:

```text
Raw CSV files
    ↓
Bronze Delta tables
    ↓
Silver cleaned and enriched tables
    ↓
Gold dimensional model
    ↓
Semantic model
    ↓
Power BI dashboard
```

## Business Objective

The platform was designed to help retail decision-makers analyse:

- weekly sales performance
- sales trends over time
- sales by store type
- department performance
- holiday sales patterns
- the relationship between sales and external features
- store and department filtering
- overall sales KPIs

## Source Dataset

The project uses the Walmart Recruiting Store Sales Forecasting dataset from Kaggle.

The main files used are:

- `train.csv`
- `stores.csv`
- `features.csv`

The Kaggle competition files `test.csv` and `sampleSubmission.csv` were not required for the initial analytics platform because this project focuses on data engineering and business intelligence rather than sales forecasting.

## Technology Stack

The project uses:

- Microsoft Fabric
- OneLake
- Fabric Lakehouse
- Apache Spark
- PySpark
- Delta Lake
- Fabric notebooks
- Fabric Data Factory pipelines
- Fabric SQL analytics endpoint
- Direct Lake semantic model
- DAX
- Power BI
- GitHub
- Visual Studio Code

## Workspace and Lakehouse

Fabric workspace:

```text
retail-optimization-fabric
```

Lakehouse:

```text
lh_retail_optimization
```

The Lakehouse stores the source files and the Bronze, Silver, and Gold Delta tables in OneLake.

## Source Data Volumes

| Dataset | Row count |
|---|---:|
| Sales | 421,570 |
| Stores | 45 |
| Features | 8,190 |

## Bronze Layer

The Bronze layer contains minimally processed Delta tables created from the raw CSV files.

Tables:

```text
bronze.sales
bronze.stores
bronze.features
```

Bronze processing includes:

- reading CSV headers correctly
- inferring initial schemas
- interpreting source `NA` values as nulls
- preserving original business values
- adding ingestion timestamps
- adding source-file metadata
- writing the results as Delta tables

Validated counts:

| Table | Row count |
|---|---:|
| `bronze.sales` | 421,570 |
| `bronze.stores` | 45 |
| `bronze.features` | 8,190 |

## Silver Layer

The Silver layer standardizes, validates, and enriches the Bronze data.

Tables:

```text
silver.sales
silver.stores
silver.features
silver.retail_sales
```

Silver processing includes:

- standardizing column names
- validating business-key uniqueness
- preserving valid null values
- standardizing store types
- joining sales with stores
- joining sales with weekly feature data
- validating that joins do not lose or multiply records

Validated counts:

| Table | Row count |
|---|---:|
| `silver.sales` | 421,570 |
| `silver.stores` | 45 |
| `silver.features` | 8,190 |
| `silver.retail_sales` | 421,570 |

Validation results:

```text
Duplicate sales keys: 0
Duplicate store keys: 0
Duplicate feature keys: 0
Missing store matches: 0
Missing feature matches: 0
```

## Gold Layer

The Gold layer contains an analytics-ready star schema.

Dimension tables:

```text
gold.dim_store
gold.dim_department
gold.dim_date
```

Fact table:

```text
gold.fact_weekly_sales
```

The fact-table grain is:

> One row per store, department, and week.

Validated counts:

| Table | Row count |
|---|---:|
| `gold.dim_store` | 45 |
| `gold.dim_department` | 81 |
| `gold.dim_date` | 143 |
| `gold.fact_weekly_sales` | 421,570 |

## Semantic Model

The semantic model is named:

```text
sm_retail_optimization
```

It contains:

- `dim_store`
- `dim_department`
- `dim_date`
- `fact_weekly_sales`

Relationships:

```text
dim_store[store_id]
    1 ───── * fact_weekly_sales[store_id]

dim_department[department_id]
    1 ───── * fact_weekly_sales[department_id]

dim_date[date]
    1 ───── * fact_weekly_sales[date]
```

All relationships are:

- active
- one-to-many
- single-direction
- dimension-to-fact

## DAX Measures

The semantic model includes:

```text
Total Sales
Average Weekly Sales
Sales Record Count
Distinct Stores
Distinct Departments
```

Expected unfiltered values:

| Measure | Result |
|---|---:|
| Total Sales | Approximately 6.74 billion |
| Average Weekly Sales | Approximately 15.98K |
| Sales Record Count | 421,570 |
| Distinct Stores | 45 |
| Distinct Departments | 81 |

## Power BI Dashboard

The report is named:

```text
rpt_retail_optimization_dashboard
```

The dashboard includes:

- Total Sales KPI
- Average Weekly Sales KPI
- Distinct Stores KPI
- Distinct Departments KPI
- Weekly Sales Trend line chart
- Total Sales by Store Type chart
- Top 10 Departments by Sales chart
- Year slicer
- Store Type slicer
- Department slicer

The slicers dynamically filter all connected measures and visuals through the semantic-model relationships.

## Pipeline Orchestration

The Fabric pipeline is named:

```text
pl_retail_optimization
```

It runs three notebook activities sequentially:

```text
Run_Bronze_Ingestion
        ↓ On success
Run_Silver_Transformations
        ↓ On success
Run_Gold_Model
```

Notebook mapping:

| Pipeline activity | Notebook |
|---|---|
| `Run_Bronze_Ingestion` | `nb_bronze_ingestion` |
| `Run_Silver_Transformations` | `nb_silver_transformations` |
| `Run_Gold_Model` | `nb_gold_model` |

The pipeline uses a Fabric workspace identity connection.

The notebooks use the same session tag to support high-concurrency session reuse and reduce Spark-capacity contention.

## Pipeline Execution Results

Successful pipeline run:

| Activity | Status |
|---|---|
| Bronze ingestion | Succeeded |
| Silver transformations | Succeeded |
| Gold model | Succeeded |

The pipeline demonstrated successful end-to-end orchestration from raw source files to analytics-ready Gold tables.

## Troubleshooting Experience

Several practical Fabric issues were encountered and resolved during the project.

### Personal Account Access

A personal email could not initially access Fabric workloads.

Resolution:

- created an Azure account
- created a Microsoft Entra tenant user
- assigned the required Fabric administration role
- enabled the required tenant settings
- activated the Fabric trial

### Fabric Trial Capacity

The Power BI trial and Fabric trial were initially confused.

Resolution:

- confirmed the Power BI trial did not provide Fabric compute
- activated a separate Fabric trial capacity
- assigned the project workspace to that capacity

### Spark Capacity Error

The following error occurred:

```text
TooManyRequestsForCapacity
HTTP 430
```

Cause:

- multiple Spark sessions were consuming the Fabric trial capacity

Resolution:

- stopped unused notebook sessions
- reviewed running jobs
- enabled pipeline high concurrency
- applied the same session tag to the notebook activities
- reran the pipeline successfully

### Empty Notebook Connection

The pipeline Notebook activity initially showed no available connection.

Resolution:

- created a workspace identity
- enabled the required tenant setting
- created a Notebook connection using workspace identity
- selected the connection in all notebook activities

## Data Quality Decisions

The following decisions were made:

- Negative weekly sales were retained because they may represent returns or business adjustments.
- Missing markdown values were preserved as nulls.
- Missing CPI and unemployment values were preserved as nulls.
- Source `NA` text values were interpreted as Spark nulls during ingestion.
- No rows were deleted without a defined business rule.
- No missing markdown values were automatically converted to zero.

## Operational Lessons

Important Fabric operational lessons include:

- OneLake is the unified storage foundation.
- A Lakehouse is a Fabric data item built on OneLake.
- Notebook DataFrames are temporary until written as Delta tables.
- Stopping a Spark session does not delete persisted Lakehouse tables.
- Fabric trial capacity is limited by both duration and available concurrent compute.
- Unused Spark sessions should be stopped to release capacity.
- SQL analytics endpoint work does not require an interactive Spark session.
- Fabric cloud items should be exported and documented before the trial expires.

## Project Backup

Permanent project evidence is stored locally and will also be uploaded to GitHub.

The repository contains:

- exported Fabric notebooks
- SQL validation queries
- DAX measures
- semantic-model documentation
- data dictionary
- pipeline documentation
- architecture documentation
- screenshots
- dashboard PDF
- project README

This ensures the project remains documented and reproducible even if the Fabric trial workspace becomes inaccessible.

## Project Outcome

The project successfully demonstrates:

- Fabric workspace administration
- OneLake and Lakehouse concepts
- medallion architecture
- PySpark transformations
- Delta table creation
- data-quality validation
- dimensional modelling
- Fabric SQL analytics
- semantic-model design
- DAX measures
- Power BI reporting
- Fabric pipeline orchestration
- workspace identity configuration
- Spark-capacity troubleshooting
- portfolio documentation

The result is a complete Microsoft Fabric retail analytics solution suitable for demonstrating practical data engineering skills.