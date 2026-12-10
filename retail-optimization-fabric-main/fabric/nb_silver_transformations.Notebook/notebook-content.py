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

# Read Bronze Delta tables from the Lakehouse

df_sales_bronze = spark.table("bronze.sales")
df_stores_bronze = spark.table("bronze.stores")
df_features_bronze = spark.table("bronze.features")

print("Sales rows:", df_sales_bronze.count())
print("Stores rows:", df_stores_bronze.count())
print("Features rows:", df_features_bronze.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Check business-key uniqueness in each Bronze table

sales_duplicates = (
    df_sales_bronze
    .groupBy("Store", "Dept", "Date")
    .count()
    .filter("count > 1")
)

stores_duplicates = (
    df_stores_bronze
    .groupBy("Store")
    .count()
    .filter("count > 1")
)

features_duplicates = (
    df_features_bronze
    .groupBy("Store", "Date")
    .count()
    .filter("count > 1")
)

print("Duplicate sales keys:", sales_duplicates.count())
print("Duplicate store keys:", stores_duplicates.count())
print("Duplicate feature keys:", features_duplicates.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    trim,
    upper
)

# Clean and standardize sales
silver_sales = (
    df_sales_bronze
    .select(
        col("Store").alias("store_id"),
        col("Dept").alias("department_id"),
        col("Date").alias("sales_date"),
        col("Weekly_Sales").alias("weekly_sales"),
        col("IsHoliday").alias("is_holiday")
    )
    .withColumn("_silver_processed_at", current_timestamp())
)

# Clean and standardize stores
silver_stores = (
    df_stores_bronze
    .select(
        col("Store").alias("store_id"),
        upper(trim(col("Type"))).alias("store_type"),
        col("Size").alias("store_size")
    )
    .withColumn("_silver_processed_at", current_timestamp())
)

# Clean and standardize features
silver_features = (
    df_features_bronze
    .select(
        col("Store").alias("store_id"),
        col("Date").alias("feature_date"),
        col("Temperature").alias("temperature"),
        col("Fuel_Price").alias("fuel_price"),
        col("MarkDown1").alias("markdown_1"),
        col("MarkDown2").alias("markdown_2"),
        col("MarkDown3").alias("markdown_3"),
        col("MarkDown4").alias("markdown_4"),
        col("MarkDown5").alias("markdown_5"),
        col("CPI").alias("cpi"),
        col("Unemployment").alias("unemployment"),
        col("IsHoliday").alias("is_holiday")
    )
    .withColumn("_silver_processed_at", current_timestamp())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(silver_sales.limit(5))
display(silver_stores.limit(5))
display(silver_features.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

silver_retail_sales = (
    silver_sales.alias("s")
    .join(
        silver_stores.alias("st"),
        col("s.store_id") == col("st.store_id"),
        "left"
    )
    .join(
        silver_features.alias("f"),
        (col("s.store_id") == col("f.store_id")) &
        (col("s.sales_date") == col("f.feature_date")),
        "left"
    )
    .select(
        col("s.store_id"),
        col("s.department_id"),
        col("s.sales_date"),
        col("s.weekly_sales"),
        col("s.is_holiday"),

        col("st.store_type"),
        col("st.store_size"),

        col("f.temperature"),
        col("f.fuel_price"),
        col("f.markdown_1"),
        col("f.markdown_2"),
        col("f.markdown_3"),
        col("f.markdown_4"),
        col("f.markdown_5"),
        col("f.cpi"),
        col("f.unemployment")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Silver sales rows:", silver_sales.count())
print("Enriched silver rows:", silver_retail_sales.count())

display(silver_retail_sales.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import sum, col

silver_retail_sales.select(
    sum(col("store_type").isNull().cast("int")).alias("missing_store_matches"),
    sum(col("temperature").isNull().cast("int")).alias("missing_feature_matches")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver.sales")

silver_stores.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver.stores")

silver_features.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver.features")

silver_retail_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver.retail_sales")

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
