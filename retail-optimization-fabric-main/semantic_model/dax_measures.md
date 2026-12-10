# DAX Measures

This document records the DAX measures created in the Microsoft Fabric semantic model for the Retail Optimization project.

## Total Sales

Calculates the total value of weekly sales across the current filter context.

```DAX
Total Sales =
SUM ( fact_weekly_sales[weekly_sales] )
```

## Average Weekly Sales

Calculates the average sales value across all weekly sales records in the current filter context.

```DAX
Average Weekly Sales =
AVERAGE ( fact_weekly_sales[weekly_sales] )
```

## Sales Record Count

Counts the number of rows in the weekly sales fact table.

```DAX
Sales Record Count =
COUNTROWS ( fact_weekly_sales )
```

## Distinct Stores

Counts the number of unique stores represented in the current filter context.

```DAX
Distinct Stores =
DISTINCTCOUNT ( fact_weekly_sales[store_id] )
```

## Distinct Departments

Counts the number of unique departments represented in the current filter context.

```DAX
Distinct Departments =
DISTINCTCOUNT ( fact_weekly_sales[department_id] )
```

## Expected Results Without Filters

When no report slicers or filters are applied, the measures should return approximately:

| Measure | Expected result |
|---|---:|
| Total Sales | 6.74 billion |
| Average Weekly Sales | 15.98K |
| Sales Record Count | 421,570 |
| Distinct Stores | 45 |
| Distinct Departments | 81 |

## Report Usage

The measures support the following report components:

- Total Sales KPI card
- Average Weekly Sales KPI card
- Distinct Stores KPI card
- Distinct Departments KPI card
- Weekly Sales Trend line chart
- Total Sales by Store Type column chart
- Top 10 Departments by Sales bar chart
- Year slicer
- Store Type slicer
- Department slicer

## Filter Behaviour

The measures respond dynamically to filters propagated from the dimension tables:

- `dim_date`
- `dim_store`
- `dim_department`

For example, selecting Store Type A changes the KPI cards and charts to show results for only Type A stores.

## Semantic Model Tables

The semantic model contains the following Gold-layer tables:

- `dim_date`
- `dim_store`
- `dim_department`
- `fact_weekly_sales`

The dimension tables filter the fact table through one-to-many relationships.

## Validation Reference

The principal unfiltered validation values are:

```text
Total Sales: 6.74bn
Average Weekly Sales: 15.98K
Sales Record Count: 421570
Distinct Stores: 45
Distinct Departments: 81
```