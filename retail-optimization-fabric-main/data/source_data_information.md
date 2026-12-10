# Source Data Information

## Dataset

This project uses the Walmart Recruiting Store Sales Forecasting dataset from Kaggle.

The dataset contains historical weekly sales data for multiple Walmart stores and departments, together with store attributes and external economic features.

## Source

Dataset name:

```text
Walmart Recruiting - Store Sales Forecasting
```

Platform:

```text
Kaggle
```

The dataset should be downloaded directly from Kaggle by anyone attempting to reproduce the project.

The raw CSV files are not included in this GitHub repository.

## Files Used

The project uses the following source files:

```text
train.csv
stores.csv
features.csv
```

The following competition files were downloaded but were not required for the current analytics implementation:

```text
test.csv
sampleSubmission.csv
```

This project focuses on data engineering, dimensional modelling, orchestration, and reporting rather than Kaggle competition prediction submission.

## Source File Descriptions

### `train.csv`

Contains historical weekly sales.

Grain:

> One row per store, department, and week.

Columns:

```text
Store
Dept
Date
Weekly_Sales
IsHoliday
```

Expected row count:

```text
421,570
```

### `stores.csv`

Contains store reference information.

Grain:

> One row per store.

Columns:

```text
Store
Type
Size
```

Expected row count:

```text
45
```

### `features.csv`

Contains weekly external features for each store.

Grain:

> One row per store and week.

Columns:

```text
Store
Date
Temperature
Fuel_Price
MarkDown1
MarkDown2
MarkDown3
MarkDown4
MarkDown5
CPI
Unemployment
IsHoliday
```

Expected row count:

```text
8,190
```

### `test.csv`

Contains future store, department, and date combinations without the target weekly sales values.

This file is intended for forecasting submissions.

It is not used in the current data engineering pipeline.

### `sampleSubmission.csv`

Contains the expected Kaggle submission format.

It is not used in the current analytics pipeline.

## Local Source File Location

The original CSV files were stored locally before upload to Microsoft Fabric.

Recommended local structure:

```text
retail-optimization-fabric/
└── data/
    └── raw/
        ├── train.csv
        ├── stores.csv
        ├── features.csv
        ├── test.csv
        └── sampleSubmission.csv
```

The `data/raw/` folder should remain excluded from GitHub.

## Fabric Source Location

The three required source files were uploaded to the Microsoft Fabric Lakehouse:

```text
lh_retail_optimization
└── Files
    ├── train.csv
    ├── stores.csv
    └── features.csv
```

These files are physically stored in OneLake through the Lakehouse item.

## Missing Values

The `features.csv` file contains missing values represented by:

```text
NA
```

During Spark ingestion, the CSV reader was configured to interpret `NA` as a null value.

Example configuration:

```python
.option("nullValue", "NA")
```

This causes numeric columns such as markdown values, CPI, and unemployment to be inferred correctly as numeric data types rather than strings.

## Negative Sales Values

The sales dataset includes some negative weekly sales values.

These values were not deleted because they may represent:

- product returns
- refunds
- accounting corrections
- sales adjustments

A production project would confirm the meaning of these values with the business before applying a filtering rule.

## Dataset Limitations

The source dataset has several limitations:

- department names are not provided
- store locations are anonymized
- store types are represented only as A, B, and C
- some markdown data is missing
- CPI and unemployment data is missing for some later records
- the historical period ends in 2012
- there is no real-time or incremental source feed

These limitations should be considered when interpreting the dashboard.

## Repository Policy

The raw Kaggle CSV files are not committed to GitHub.

Reasons include:

- avoiding unnecessary repository size
- preserving the original data-distribution method
- reducing licensing and redistribution concerns
- requiring users to obtain the source from Kaggle directly

The repository contains:

- source descriptions
- schemas
- row counts
- notebook logic
- SQL validation
- documentation
- screenshots
- dashboard evidence

## Reproduction Steps

To reproduce the project:

1. Download the Walmart dataset from Kaggle.
2. Extract the source files.
3. Upload `train.csv`, `stores.csv`, and `features.csv` to the Lakehouse Files area.
4. Attach the Lakehouse to the Fabric notebooks.
5. Run the Bronze notebook.
6. Run the Silver notebook.
7. Run the Gold notebook.
8. Create the semantic model.
9. Configure the relationships and DAX measures.
10. Build the Power BI report.
11. Configure and run the Fabric pipeline.

## Expected Validation Counts

After successful processing:

### Bronze

```text
bronze.sales: 421570
bronze.stores: 45
bronze.features: 8190
```

### Silver

```text
silver.sales: 421570
silver.stores: 45
silver.features: 8190
silver.retail_sales: 421570
```

### Gold

```text
gold.dim_store: 45
gold.dim_department: 81
gold.dim_date: 143
gold.fact_weekly_sales: 421570
```