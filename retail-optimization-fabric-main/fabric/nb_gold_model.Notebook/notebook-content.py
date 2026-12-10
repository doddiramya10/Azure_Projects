# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d9b903ee-a666-46c4-8437-267e8ac12725",
# META       "default_lakehouse_name": "lh_retail_optimization",
# META       "default_lakehouse_workspace_id": "9071b9bf-6f14-4c10-8df1-a3b266eee0a7",
# META       "known_lakehouses": [
# META         {
# META           "id": "d9b903ee-a666-46c4-8437-267e8ac12725"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Read Silver Delta tables

df_retail_sales = spark.table("silver.retail_sales")
df_stores = spark.table("silver.stores")

print("Retail sales rows:", df_retail_sales.count())
print("Store rows:", df_stores.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, current_timestamp

dim_store = (
    df_stores
    .select(
        col("store_id"),
        col("store_type"),
        col("store_size")
    )
    .dropDuplicates(["store_id"])
    .withColumn("_gold_processed_at", current_timestamp())
)

print("dim_store rows:", dim_store.count())

display(
    dim_store
    .orderBy("store_id")
    .limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, current_timestamp

dim_department = (
    df_retail_sales
    .select(
        col("department_id")
    )
    .dropDuplicates(["department_id"])
    .withColumn("_gold_processed_at", current_timestamp())
)

print("dim_department rows:", dim_department.count())

display(
    dim_department
    .orderBy("department_id")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col,
    year,
    quarter,
    month,
    date_format,
    weekofyear,
    dayofmonth,
    dayofweek,
    current_timestamp
)

dim_date = (
    df_retail_sales
    .select(
        col("sales_date").alias("date"),
        col("is_holiday")
    )
    .dropDuplicates(["date"])
    .withColumn("year", year(col("date")))
    .withColumn("quarter", quarter(col("date")))
    .withColumn("month", month(col("date")))
    .withColumn("month_name", date_format(col("date"), "MMMM"))
    .withColumn("week_of_year", weekofyear(col("date")))
    .withColumn("day_of_month", dayofmonth(col("date")))
    .withColumn("day_of_week", dayofweek(col("date")))
    .withColumn("_gold_processed_at", current_timestamp())
)

print("dim_date rows:", dim_date.count())

display(
    dim_date
    .orderBy("date")
    .limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, current_timestamp

fact_weekly_sales = (
    df_retail_sales
    .select(
        col("store_id"),
        col("department_id"),
        col("sales_date").alias("date"),
        col("weekly_sales"),
        col("temperature"),
        col("fuel_price"),
        col("markdown_1"),
        col("markdown_2"),
        col("markdown_3"),
        col("markdown_4"),
        col("markdown_5"),
        col("cpi"),
        col("unemployment")
    )
    .withColumn("_gold_processed_at", current_timestamp())
)

print("fact_weekly_sales rows:", fact_weekly_sales.count())

display(
    fact_weekly_sales
    .orderBy("store_id", "department_id", "date")
    .limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_store.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold.dim_store")

dim_department.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold.dim_department")

dim_date.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold.dim_date")

fact_weekly_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold.fact_weekly_sales")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("gold.dim_store:", spark.table("gold.dim_store").count())
print("gold.dim_department:", spark.table("gold.dim_department").count())
print("gold.dim_date:", spark.table("gold.dim_date").count())
print("gold.fact_weekly_sales:", spark.table("gold.fact_weekly_sales").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("gold.dim_store:", spark.table("gold.dim_store").count())
print("gold.dim_department:", spark.table("gold.dim_department").count())
print("gold.dim_date:", spark.table("gold.dim_date").count())
print("gold.fact_weekly_sales:", spark.table("gold.fact_weekly_sales").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("silver.sales:", spark.table("silver.sales").count())
print("silver.stores:", spark.table("silver.stores").count())
print("silver.features:", spark.table("silver.features").count())
print("silver.retail_sales:", spark.table("silver.retail_sales").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("bronze.sales:", spark.table("bronze.sales").count())
print("bronze.stores:", spark.table("bronze.stores").count())
print("bronze.features:", spark.table("bronze.features").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
