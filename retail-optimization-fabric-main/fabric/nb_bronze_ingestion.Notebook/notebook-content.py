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

# Read the raw Walmart sales CSV
df_train = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("Files/train.csv")
)

# Inspect Spark's inferred data types
df_train.printSchema()

# Preview the first 10 rows
display(df_train.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Basic validation of the training dataset

print("Row count:", df_train.count())

df_train.select(
    "Store",
    "Dept",
    "Date",
    "Weekly_Sales",
    "IsHoliday"
).summary().show()

# Check for null values
from pyspark.sql.functions import col, sum

df_train.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in df_train.columns
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Read stores.csv
df_stores = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("Files/stores.csv")
)

# Read features.csv
df_features = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("Files/features.csv")
)

print("STORES SCHEMA")
df_stores.printSchema()
print("Stores row count:", df_stores.count())

display(df_stores.limit(10))

print("FEATURES SCHEMA")
df_features.printSchema()
print("Features row count:", df_features.count())

display(df_features.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Re-read features.csv and treat "NA" as a missing value

df_features = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .option("nullValue", "NA")
    .csv("Files/features.csv")
)

df_features.printSchema()

display(df_features.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, sum

# Count null values in each features column
df_features.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in df_features.columns
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_stores.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in df_stores.columns
]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import current_timestamp, lit

bronze_sales = (
    df_train
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", lit("train.csv"))
)

bronze_stores = (
    df_stores
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", lit("stores.csv"))
)

bronze_features = (
    df_features
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", lit("features.csv"))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Re-read train.csv
df_train = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("Files/train.csv")
)

# Re-read stores.csv
df_stores = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("Files/stores.csv")
)

# Re-read features.csv
df_features = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .option("nullValue", "NA")
    .csv("Files/features.csv")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import current_timestamp, lit

bronze_sales = (
    df_train
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", lit("train.csv"))
)

bronze_stores = (
    df_stores
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", lit("stores.csv"))
)

bronze_features = (
    df_features
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", lit("features.csv"))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bronze_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("bronze.sales")

bronze_stores.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("bronze.stores")

bronze_features.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("bronze.features")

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

# CELL ********************

display(
    spark.table("bronze.sales")
    .select("Store", "Dept", "Date", "Weekly_Sales", "_ingested_at", "_source_file")
    .limit(5)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
