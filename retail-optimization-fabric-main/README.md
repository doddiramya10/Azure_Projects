# Retail Optimization Platform using Microsoft Fabric

An end-to-end retail analytics platform built with Microsoft Fabric using the Walmart Recruiting Store Sales Forecasting dataset.

The project demonstrates data ingestion, transformation, dimensional modelling, orchestration, semantic modelling, and Power BI reporting using a Bronze, Silver, and Gold medallion architecture.

## Project Overview

The solution processes historical Walmart sales data through the following workflow:

```text
Raw CSV files
    ↓
Microsoft Fabric Lakehouse
    ↓
Bronze Delta tables
    ↓
Silver cleaned and enriched tables
    ↓
Gold star schema
    ↓
Direct Lake semantic model
    ↓
Power BI dashboard
```

The complete workflow is orchestrated using a Microsoft Fabric Data Factory pipeline.

## Business Objective

The platform supports analysis of:

- total retail sales
- average weekly sales
- weekly sales trends
- store-type performance
- department performance
- holiday periods
- store size
- temperature
- fuel prices
- promotional markdowns
- CPI and unemployment data

## Technology Stack

- Microsoft Fabric
- OneLake
- Fabric Lakehouse
- Apache Spark
- PySpark
- Delta Lake
- Fabric notebooks
- Fabric Data Factory pipelines
- SQL analytics endpoint
- Direct Lake semantic model
- DAX
- Power BI
- Visual Studio Code
- GitHub

## Dataset

The project uses the Kaggle dataset:

```text
Walmart Recruiting - Store Sales Forecasting
```

Files used:

```text
train.csv
stores.csv
features.csv
```

Source row counts:

| File | Rows |
|---|---:|
| `train.csv` | 421,570 |
| `stores.csv` | 45 |
| `features.csv` | 8,190 |

The raw CSV files are not included in this repository. See:

```text
data/source_data_information.md
```

for download and reproduction instructions.

## Project Architecture

### Bronze Layer

The Bronze layer preserves source values while converting the CSV files into Delta tables.

Tables:

```text
bronze.sales
bronze.stores
bronze.features
```

Processing includes:

- reading CSV headers
- inferring schemas
- interpreting `NA` as null
- adding ingestion timestamps
- recording source filenames
- persisting Delta tables

Validated counts:

| Table | Rows |
|---|---:|
| `bronze.sales` | 421,570 |
| `bronze.stores` | 45 |
| `bronze.features` | 8,190 |

### Silver Layer

The Silver layer standardizes, validates, and enriches the Bronze data.

Tables:

```text
silver.sales
silver.stores
silver.features
silver.retail_sales
```

Processing includes:

- standardized column names
- business-key validation
- duplicate detection
- store enrichment
- feature enrichment
- missing-match validation
- cleaned Delta table creation

Validated counts:

| Table | Rows |
|---|---:|
| `silver.sales` | 421,570 |
| `silver.stores` | 45 |
| `silver.features` | 8,190 |
| `silver.retail_sales` | 421,570 |

Quality results:

```text
Duplicate sales keys: 0
Duplicate store keys: 0
Duplicate feature keys: 0
Missing store matches: 0
Missing feature matches: 0
```

### Gold Layer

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

Fact-table grain:

> One row per store, department, and week.

Validated counts:

| Table | Rows |
|---|---:|
| `gold.dim_store` | 45 |
| `gold.dim_department` | 81 |
| `gold.dim_date` | 143 |
| `gold.fact_weekly_sales` | 421,570 |

## Star Schema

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

All relationships are:

- active
- one-to-many
- single-direction
- dimension-to-fact

## Semantic Model

Semantic model:

```text
sm_retail_optimization
```

The semantic model contains the four Gold-layer tables and supports Direct Lake reporting.

DAX measures include:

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

Report:

```text
rpt_retail_optimization_dashboard
```

The report includes:

- Total Sales KPI
- Average Weekly Sales KPI
- Distinct Stores KPI
- Distinct Departments KPI
- Weekly Sales Trend
- Total Sales by Store Type
- Top 10 Departments by Sales
- Year slicer
- Store Type slicer
- Department slicer

Dashboard evidence is available in:

```text
screenshots/dashboard_default.png
```

## Pipeline Orchestration

Pipeline:

```text
pl_retail_optimization
```

Execution order:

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

The pipeline uses:

- Notebook activities
- success dependencies
- workspace identity authentication
- a shared Spark session tag
- high-concurrency session reuse
- scheduled execution
- Fabric monitoring and run history

## Successful Pipeline Run

The complete pipeline successfully executed all three notebook activities.

| Activity | Status | Duration |
|---|---|---:|
| Bronze ingestion | Succeeded | 1 minute 51 seconds |
| Silver transformations | Succeeded | 1 minute 24 seconds |
| Gold model | Succeeded | 1 minute 8 seconds |

Evidence:

```text
screenshots/pipeline_run_success.png
```

## Capacity Troubleshooting

An earlier pipeline run failed with:

```text
TooManyRequestsForCapacity
HTTP 430
```

The error occurred because Fabric trial capacity could not create another Spark session.

The issue was resolved by:

- stopping unused Spark sessions
- reviewing active jobs
- enabling high concurrency
- applying the same session tag to all notebook activities
- rerunning the pipeline after capacity was released

Failure evidence:

```text
screenshots/pipeline_capacity_failure.png
```

This troubleshooting case is documented because it demonstrates practical Fabric capacity management rather than only the final successful result.

## Repository Structure

```text
retail-optimization-fabric/
│
├── dashboard/
│   └── retail_optimization_dashboard.pdf
│
├── data/
│   └── source_data_information.md
│
├── docs/
│   ├── data_dictionary.md
│   ├── medallion_architecture.md
│   └── project_summary.md
│
├── notebooks/
│   ├── nb_bronze_ingestion.ipynb
│   ├── nb_silver_transformations.ipynb
│   └── nb_gold_model.ipynb
│
├── pipelines/
│   └── pipeline_documentation.md
│
├── screenshots/
│   ├── bronze_validation_counts.png
│   ├── dashboard_default.png
│   ├── gold_validation_counts.png
│   ├── pipeline_capacity_failure.jpeg
│   ├── pipeline_run_success.png
│   ├── pipeline_schedule.png
│   ├── semantic_model_relationships.png
│   └── silver_validation_counts.png
│
├── semantic_model/
│   ├── dax_measures.md
│   └── relationships.md
│
├── sql/
│   └── gold_validation_queries.sql
│
├── .gitignore
└── README.md
```

## Data Quality Decisions

The project applies the following rules:

- source files remain unchanged
- duplicate business keys are checked
- joins must not lose sales records
- joins must not multiply sales records
- required fact keys must not be null
- negative weekly sales are retained
- missing markdown values remain null
- missing CPI and unemployment values remain null
- no rows are removed without a defined business rule

## SQL Validation

The SQL validation file includes:

- table row-count checks
- duplicate key checks
- fact-to-dimension integrity checks
- null checks
- KPI reconciliation
- monthly sales analysis
- Top 10 department analysis

File:

```text
sql/gold_validation_queries.sql
```

## Reproduction Steps

1. Create a Microsoft Fabric workspace.
2. Create a Fabric Lakehouse named `lh_retail_optimization`.
3. Download the Walmart dataset from Kaggle.
4. Upload `train.csv`, `stores.csv`, and `features.csv`.
5. Import the three notebooks.
6. Attach the Lakehouse to each notebook.
7. Run `nb_bronze_ingestion`.
8. Run `nb_silver_transformations`.
9. Run `nb_gold_model`.
10. Validate the Bronze, Silver, and Gold row counts.
11. Create a semantic model using the Gold tables.
12. Add the three star-schema relationships.
13. Create the documented DAX measures.
14. Build the Power BI report.
15. Create a workspace identity.
16. Create the Notebook connection.
17. Build the Fabric pipeline.
18. Connect the notebook activities using success dependencies.
19. Configure the shared session tag.
20. Validate and run the pipeline.
21. Configure the schedule.
22. Review the pipeline through Fabric monitoring.

## Current Limitations

The current solution is designed as a portfolio and learning implementation.

Limitations include:

- static source files
- full-table overwrite processing
- no incremental loading
- no Delta merge logic
- no watermark tracking
- no automated rejection table
- no failure notifications
- no separate development, testing, and production workspaces
- Fabric trial capacity limitations

## Future Improvements

Potential production enhancements include:

- incremental ingestion
- Delta merge operations
- parameterized notebooks
- dynamic source paths
- audit and control tables
- rejected-record handling
- data-quality failure branches
- pipeline notifications
- Git integration
- CI/CD
- deployment pipelines
- environment-based configuration
- automated testing
- forecasting models

## Key Learning Outcomes

This project demonstrates:

- Fabric workspace setup
- Fabric trial-capacity management
- OneLake and Lakehouse concepts
- PySpark processing
- Delta table creation
- medallion architecture
- business-key validation
- dimensional modelling
- SQL analytics
- Direct Lake semantic modelling
- DAX
- Power BI reporting
- Fabric Data Factory pipelines
- workspace identity authentication
- Spark session management
- pipeline scheduling
- run monitoring
- troubleshooting and documentation

## Project Status

```text
Completed
```

The project successfully processes raw retail data through Bronze, Silver, and Gold layers and publishes the results through an interactive Microsoft Fabric Power BI report.