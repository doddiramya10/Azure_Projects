-- ============================================================
-- Retail Optimization Fabric
-- Gold Layer Validation Queries
-- ============================================================

-- 1. Validate Gold table row counts
SELECT COUNT(*) AS dim_store_rows
FROM gold.dim_store;

SELECT COUNT(*) AS dim_department_rows
FROM gold.dim_department;

SELECT COUNT(*) AS dim_date_rows
FROM gold.dim_date;

SELECT COUNT(*) AS fact_weekly_sales_rows
FROM gold.fact_weekly_sales;


-- Expected results:
-- dim_store_rows: 45
-- dim_department_rows: 81
-- dim_date_rows: 143
-- fact_weekly_sales_rows: 421570


-- 2. Check duplicate store keys
SELECT
    store_id,
    COUNT(*) AS duplicate_count
FROM gold.dim_store
GROUP BY store_id
HAVING COUNT(*) > 1;


-- 3. Check duplicate department keys
SELECT
    department_id,
    COUNT(*) AS duplicate_count
FROM gold.dim_department
GROUP BY department_id
HAVING COUNT(*) > 1;


-- 4. Check duplicate date keys
SELECT
    date,
    COUNT(*) AS duplicate_count
FROM gold.dim_date
GROUP BY date
HAVING COUNT(*) > 1;


-- 5. Check duplicate fact-table business keys
SELECT
    store_id,
    department_id,
    date,
    COUNT(*) AS duplicate_count
FROM gold.fact_weekly_sales
GROUP BY
    store_id,
    department_id,
    date
HAVING COUNT(*) > 1;


-- 6. Check missing dimension matches
SELECT
    SUM(
        CASE
            WHEN s.store_id IS NULL THEN 1
            ELSE 0
        END
    ) AS missing_store_matches,

    SUM(
        CASE
            WHEN d.department_id IS NULL THEN 1
            ELSE 0
        END
    ) AS missing_department_matches,

    SUM(
        CASE
            WHEN dt.date IS NULL THEN 1
            ELSE 0
        END
    ) AS missing_date_matches

FROM gold.fact_weekly_sales AS f

LEFT JOIN gold.dim_store AS s
    ON f.store_id = s.store_id

LEFT JOIN gold.dim_department AS d
    ON f.department_id = d.department_id

LEFT JOIN gold.dim_date AS dt
    ON f.date = dt.date;


-- Expected result:
-- missing_store_matches: 0
-- missing_department_matches: 0
-- missing_date_matches: 0


-- 7. Check null values in key fact-table fields
SELECT
    SUM(CASE WHEN store_id IS NULL THEN 1 ELSE 0 END) AS null_store_ids,
    SUM(CASE WHEN department_id IS NULL THEN 1 ELSE 0 END) AS null_department_ids,
    SUM(CASE WHEN date IS NULL THEN 1 ELSE 0 END) AS null_dates,
    SUM(CASE WHEN weekly_sales IS NULL THEN 1 ELSE 0 END) AS null_weekly_sales
FROM gold.fact_weekly_sales;


-- Expected result:
-- All values should be 0


-- 8. Validate total sales and average weekly sales
SELECT
    SUM(weekly_sales) AS total_sales,
    AVG(weekly_sales) AS average_weekly_sales,
    COUNT(*) AS sales_record_count,
    COUNT(DISTINCT store_id) AS distinct_stores,
    COUNT(DISTINCT department_id) AS distinct_departments
FROM gold.fact_weekly_sales;


-- Approximate expected results:
-- total_sales: 6.74 billion
-- average_weekly_sales: 15981.26
-- sales_record_count: 421570
-- distinct_stores: 45
-- distinct_departments: 81


-- 9. Monthly sales by store type
SELECT
    dt.year,
    dt.month,
    dt.month_name,
    s.store_type,
    SUM(f.weekly_sales) AS total_sales
FROM gold.fact_weekly_sales AS f

INNER JOIN gold.dim_date AS dt
    ON f.date = dt.date

INNER JOIN gold.dim_store AS s
    ON f.store_id = s.store_id

GROUP BY
    dt.year,
    dt.month,
    dt.month_name,
    s.store_type

ORDER BY
    dt.year,
    dt.month,
    s.store_type;


-- 10. Top 10 departments by total sales
SELECT TOP 10
    department_id,
    SUM(weekly_sales) AS total_sales
FROM gold.fact_weekly_sales
GROUP BY department_id
ORDER BY total_sales DESC;