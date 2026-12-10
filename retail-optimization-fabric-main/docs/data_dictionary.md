# Data Dictionary

This document describes the datasets and tables used in the Microsoft Fabric Retail Optimization project.

## Source Files

The project uses the Walmart Recruiting Store Sales Forecasting dataset.

### `train.csv`

Grain:

> One row per store, department, and week.

| Column | Data type | Description |
|---|---|---|
| `Store` | Integer | Unique store identifier |
| `Dept` | Integer | Department identifier |
| `Date` | Date | Weekly sales date |
| `Weekly_Sales` | Double | Weekly sales value for the store and department |
| `IsHoliday` | Boolean | Indicates whether the week includes a special holiday |

Source row count:

```text
421,570
```

### `stores.csv`

Grain:

> One row per store.

| Column | Data type | Description |
|---|---|---|
| `Store` | Integer | Unique store identifier |
| `Type` | String | Store classification: A, B, or C |
| `Size` | Integer | Store size |

Source row count:

```text
45
```

### `features.csv`

Grain:

> One row per store and week.

| Column | Data type | Description |
|---|---|---|
| `Store` | Integer | Unique store identifier |
| `Date` | Date | Weekly feature date |
| `Temperature` | Double | Average temperature for the store location |
| `Fuel_Price` | Double | Regional fuel price |
| `MarkDown1` | Double | Promotional markdown value |
| `MarkDown2` | Double | Promotional markdown value |
| `MarkDown3` | Double | Promotional markdown value |
| `MarkDown4` | Double | Promotional markdown value |
| `MarkDown5` | Double | Promotional markdown value |
| `CPI` | Double | Consumer Price Index |
| `Unemployment` | Double | Unemployment rate |
| `IsHoliday` | Boolean | Indicates whether the week includes a special holiday |

Source row count:

```text
8,190
```

The source uses `NA` for missing values in several numeric fields. During ingestion, Spark interprets `NA` as `NULL`.

## Bronze Layer

The Bronze layer contains minimally processed Delta tables created from the raw CSV files.

### `bronze.sales`

Grain:

> One row per store, department, and week.

| Column | Data type | Description |
|---|---|---|
| `Store` | Integer | Store identifier |
| `Dept` | Integer | Department identifier |
| `Date` | Date | Weekly sales date |
| `Weekly_Sales` | Double | Weekly sales value |
| `IsHoliday` | Boolean | Holiday flag |
| `_ingested_at` | Timestamp | Timestamp when the record was written to Bronze |
| `_source_file` | String | Original source filename |

Validated row count:

```text
421,570
```

### `bronze.stores`

Grain:

> One row per store.

| Column | Data type | Description |
|---|---|---|
| `Store` | Integer | Store identifier |
| `Type` | String | Store type |
| `Size` | Integer | Store size |
| `_ingested_at` | Timestamp | Timestamp when the record was written to Bronze |
| `_source_file` | String | Original source filename |

Validated row count:

```text
45
```

### `bronze.features`

Grain:

> One row per store and week.

| Column | Data type | Description |
|---|---|---|
| `Store` | Integer | Store identifier |
| `Date` | Date | Weekly feature date |
| `Temperature` | Double | Average temperature |
| `Fuel_Price` | Double | Fuel price |
| `MarkDown1` | Double | Promotional markdown value |
| `MarkDown2` | Double | Promotional markdown value |
| `MarkDown3` | Double | Promotional markdown value |
| `MarkDown4` | Double | Promotional markdown value |
| `MarkDown5` | Double | Promotional markdown value |
| `CPI` | Double | Consumer Price Index |
| `Unemployment` | Double | Unemployment rate |
| `IsHoliday` | Boolean | Holiday flag |
| `_ingested_at` | Timestamp | Timestamp when the record was written to Bronze |
| `_source_file` | String | Original source filename |

Validated row count:

```text
8,190
```

## Silver Layer

The Silver layer standardizes column names, validates business keys, and enriches the sales data.

### `silver.sales`

Grain:

> One row per store, department, and week.

| Column | Data type | Description |
|---|---|---|
| `store_id` | Integer | Store identifier |
| `department_id` | Integer | Department identifier |
| `sales_date` | Date | Weekly sales date |
| `weekly_sales` | Double | Weekly sales value |
| `is_holiday` | Boolean | Holiday flag |
| `_silver_processed_at` | Timestamp | Silver processing timestamp |

Validated row count:

```text
421,570
```

### `silver.stores`

Grain:

> One row per store.

| Column | Data type | Description |
|---|---|---|
| `store_id` | Integer | Store identifier |
| `store_type` | String | Standardized store type |
| `store_size` | Integer | Store size |
| `_silver_processed_at` | Timestamp | Silver processing timestamp |

Validated row count:

```text
45
```

### `silver.features`

Grain:

> One row per store and week.

| Column | Data type | Description |
|---|---|---|
| `store_id` | Integer | Store identifier |
| `feature_date` | Date | Weekly feature date |
| `temperature` | Double | Average temperature |
| `fuel_price` | Double | Fuel price |
| `markdown_1` | Double | Promotional markdown value |
| `markdown_2` | Double | Promotional markdown value |
| `markdown_3` | Double | Promotional markdown value |
| `markdown_4` | Double | Promotional markdown value |
| `markdown_5` | Double | Promotional markdown value |
| `cpi` | Double | Consumer Price Index |
| `unemployment` | Double | Unemployment rate |
| `is_holiday` | Boolean | Holiday flag |
| `_silver_processed_at` | Timestamp | Silver processing timestamp |

Validated row count:

```text
8,190
```

### `silver.retail_sales`

Grain:

> One row per store, department, and week.

| Column | Data type | Description |
|---|---|---|
| `store_id` | Integer | Store identifier |
| `department_id` | Integer | Department identifier |
| `sales_date` | Date | Weekly sales date |
| `weekly_sales` | Double | Weekly sales value |
| `is_holiday` | Boolean | Holiday flag |
| `store_type` | String | Store type |
| `store_size` | Integer | Store size |
| `temperature` | Double | Average temperature |
| `fuel_price` | Double | Fuel price |
| `markdown_1` | Double | Promotional markdown value |
| `markdown_2` | Double | Promotional markdown value |
| `markdown_3` | Double | Promotional markdown value |
| `markdown_4` | Double | Promotional markdown value |
| `markdown_5` | Double | Promotional markdown value |
| `cpi` | Double | Consumer Price Index |
| `unemployment` | Double | Unemployment rate |

Validated row count:

```text
421,570
```

Validation results:

```text
Duplicate sales keys: 0
Duplicate store keys: 0
Duplicate feature keys: 0
Missing store matches: 0
Missing feature matches: 0
```

## Gold Layer

The Gold layer contains analytics-ready dimension and fact tables.

### `gold.dim_store`

Grain:

> One row per store.

| Column | Data type | Description |
|---|---|---|
| `store_id` | Integer | Store business key |
| `store_type` | String | Store classification |
| `store_size` | Integer | Store size |
| `_gold_processed_at` | Timestamp | Gold processing timestamp |

Validated row count:

```text
45
```

### `gold.dim_department`

Grain:

> One row per department represented in the sales dataset.

| Column | Data type | Description |
|---|---|---|
| `department_id` | Integer | Department business key |
| `_gold_processed_at` | Timestamp | Gold processing timestamp |

Validated row count:

```text
81
```

### `gold.dim_date`

Grain:

> One row per distinct weekly sales date.

| Column | Data type | Description |
|---|---|---|
| `date` | Date | Calendar date |
| `is_holiday` | Boolean | Holiday flag |
| `year` | Integer | Calendar year |
| `quarter` | Integer | Calendar quarter |
| `month` | Integer | Calendar month number |
| `month_name` | String | Calendar month name |
| `week_of_year` | Integer | Week number within the year |
| `day_of_month` | Integer | Day number within the month |
| `day_of_week` | Integer | Spark day-of-week number |
| `_gold_processed_at` | Timestamp | Gold processing timestamp |

Validated row count:

```text
143
```

### `gold.fact_weekly_sales`

Grain:

> One row per store, department, and week.

| Column | Data type | Description |
|---|---|---|
| `store_id` | Integer | Store key |
| `department_id` | Integer | Department key |
| `date` | Date | Date key |
| `weekly_sales` | Double | Weekly sales value |
| `temperature` | Double | Average temperature |
| `fuel_price` | Double | Fuel price |
| `markdown_1` | Double | Promotional markdown value |
| `markdown_2` | Double | Promotional markdown value |
| `markdown_3` | Double | Promotional markdown value |
| `markdown_4` | Double | Promotional markdown value |
| `markdown_5` | Double | Promotional markdown value |
| `cpi` | Double | Consumer Price Index |
| `unemployment` | Double | Unemployment rate |
| `_gold_processed_at` | Timestamp | Gold processing timestamp |

Validated row count:

```text
421,570
```

## Key Data Quality Rules

The following rules were validated during processing:

- `Store + Dept + Date` must be unique in sales data.
- `Store` must be unique in store reference data.
- `Store + Date` must be unique in feature data.
- Gold dimension keys must be unique.
- Gold fact records must match valid store, department, and date dimensions.
- Required fact keys must not contain null values.
- Missing markdown, CPI, and unemployment values are preserved as nulls.
- Negative weekly sales values are retained because they may represent returns or adjustments.