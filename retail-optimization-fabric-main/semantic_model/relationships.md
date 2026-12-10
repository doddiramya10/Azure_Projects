# Semantic Model Relationships

This document records the relationships used in the Microsoft Fabric semantic model for the Retail Optimization project.

## Model Design

The semantic model follows a star schema.

The central fact table is:

```text
fact_weekly_sales
```

The supporting dimension tables are:

```text
dim_store
dim_department
dim_date
```

## Relationship 1: Store

```text
dim_store[store_id]
    1 ───── * 
fact_weekly_sales[store_id]
```

Configuration:

| Property | Value |
|---|---|
| Cardinality | One-to-many |
| One side | `dim_store` |
| Many side | `fact_weekly_sales` |
| Cross-filter direction | Single |
| Active relationship | Yes |

Purpose:

This relationship allows store attributes such as store type and store size to filter weekly sales records.

## Relationship 2: Department

```text
dim_department[department_id]
    1 ───── *
fact_weekly_sales[department_id]
```

Configuration:

| Property | Value |
|---|---|
| Cardinality | One-to-many |
| One side | `dim_department` |
| Many side | `fact_weekly_sales` |
| Cross-filter direction | Single |
| Active relationship | Yes |

Purpose:

This relationship allows department-level analysis and filtering of weekly sales.

## Relationship 3: Date

```text
dim_date[date]
    1 ───── *
fact_weekly_sales[date]
```

Configuration:

| Property | Value |
|---|---|
| Cardinality | One-to-many |
| One side | `dim_date` |
| Many side | `fact_weekly_sales` |
| Cross-filter direction | Single |
| Active relationship | Yes |

Purpose:

This relationship supports time-based analysis using year, quarter, month, week, and holiday attributes.

## Model Shape

```text
                 dim_date
                    |
                    |
dim_store ── fact_weekly_sales ── dim_department
```

The dimension tables do not connect directly to one another.

## Verified Table Sizes

| Table | Row count |
|---|---:|
| `dim_store` | 45 |
| `dim_department` | 81 |
| `dim_date` | 143 |
| `fact_weekly_sales` | 421,570 |

## Relationship Validation

The relationships were validated by:

- confirming one-to-many cardinality
- confirming the dimension tables are on the one side
- confirming `fact_weekly_sales` is on the many side
- confirming single-direction filtering
- confirming all relationships are active
- testing report slicers against KPI cards and charts
- validating that no fact rows had missing dimension matches

Expected missing dimension matches:

```text
missing_store_matches: 0
missing_department_matches: 0
missing_date_matches: 0
```

## Filter Propagation

Filters flow from the dimensions to the fact table:

```text
dim_store
dim_department
dim_date
      ↓
fact_weekly_sales
```

This allows report slicers such as Year, Store Type, and Department to update all connected measures and visuals.