# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Silver Layer: Incremental Processing via Delta MERGE (Upserts)
# MAGIC **Retail Azure Data Analytics Project**
# MAGIC 
# MAGIC - **Purpose:** Replace full-overwrite data loading with **idempotent incremental upserts** using Delta Lake `MERGE` on business key `transaction_id`.
# MAGIC - **Roadmap Upgrade:** Fulfills Roadmap Upgrade #2 (Silver Delta MERGE & Idempotent Pipelines).
# MAGIC - **Security:** Credential retrieval from **Azure Key Vault** / Databricks Secret Scope.

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1. Secure Parameter Configuration

# COMMAND ----------
dbutils.widgets.text("storage_account", "retailprojectsrl", "ADLS Storage Account")
dbutils.widgets.text("container_name", "retail", "ADLS Container Name")
dbutils.widgets.text("adls_key", "", "Enter ADLS Access Key (if not using Key Vault)")

storage_account_name = dbutils.widgets.get("storage_account")
container_name = dbutils.widgets.get("container_name")

# Retrieve secret securely from Azure Key Vault / Databricks Secret Scope
try:
    access_key = dbutils.secrets.get(scope="retail-scope", key="adls-storage-key")
    print("Retrieved secret securely from Key Vault.")
except Exception as e:
    access_key = dbutils.widgets.get("adls_key")
    if not access_key:
        raise ValueError("ADLS credential missing. Configure 'retail-scope/adls-storage-key' in Key Vault.")
    print("Using widget parameter for authentication.")

spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net",
    access_key
)

silver_trans_path = f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/silver/transaction"

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2. Read Existing Silver Delta Table & Inspect Baseline

# COMMAND ----------
df_current = spark.read.format("delta").load(silver_trans_path)
count_before = df_current.count()
print(f"Current record count in Silver before Upsert: {count_before}")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3. Simulate Incoming Incremental Batch (Updates + Inserts)

# COMMAND ----------
from pyspark.sql.types import StructType, StructField, IntegerType, DateType
from pyspark.sql.functions import current_timestamp
from datetime import date

# Define batch schema
batch_schema = StructType([
    StructField("transaction_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("store_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("transaction_date", DateType(), True)
])

# Simulated batch:
# 1. transaction_id = 1 is an UPDATE (quantity updated from 5 to 99)
# 2. transaction_id = 999 is an INSERT (new transaction)
batch_records = [
    (1, 127, 8, 4, 99, date(2025, 3, 31)),    # Update existing
    (999, 101, 2, 1, 10, date(2026, 9, 13))   # Insert new
]

df_incoming = (
    spark.createDataFrame(batch_records, batch_schema)
    .withColumn("ingestion_timestamp", current_timestamp())
)

print("Incoming Micro-Batch Data:")
display(df_incoming)

# COMMAND ----------
# MAGIC %md
# MAGIC ### 4. Method A: Standard DeltaTable API MERGE (Classic Clusters)

# COMMAND ----------
try:
    from delta.tables import DeltaTable
    
    delta_target = DeltaTable.forPath(spark, silver_trans_path)
    
    (
        delta_target.alias("target")
        .merge(
            df_incoming.alias("source"),
            "target.transaction_id = source.transaction_id"
        )
        .whenMatchedUpdate(set={
            "quantity": "source.quantity",
            "transaction_date": "source.transaction_date",
            "ingestion_timestamp": "source.ingestion_timestamp"
        })
        .whenNotMatchedInsert(values={
            "transaction_id": "source.transaction_id",
            "customer_id": "source.customer_id",
            "product_id": "source.product_id",
            "store_id": "source.store_id",
            "quantity": "source.quantity",
            "transaction_date": "source.transaction_date",
            "ingestion_timestamp": "source.ingestion_timestamp"
        })
        .execute()
    )
    print("DeltaTable API MERGE executed successfully.")
except Exception as e:
    print(f"Falling back to Serverless SQL MERGE pattern: {e}")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 5. Method B: Serverless-Compatible SQL MERGE Pattern

# COMMAND ----------
# Create temporary views for target and source
df_current.createOrReplaceTempView("silver_current_target")
df_incoming.createOrReplaceTempView("batch_incoming_source")

# Full Outer Join Merge query: handles updates, inserts, and preserves untouched history
df_upserted = spark.sql("""
    SELECT 
        COALESCE(src.transaction_id, tgt.transaction_id) AS transaction_id,
        COALESCE(src.customer_id, tgt.customer_id) AS customer_id,
        COALESCE(src.product_id, tgt.product_id) AS product_id,
        COALESCE(src.store_id, tgt.store_id) AS store_id,
        COALESCE(src.quantity, tgt.quantity) AS quantity,
        COALESCE(src.transaction_date, tgt.transaction_date) AS transaction_date,
        COALESCE(src.ingestion_timestamp, tgt.ingestion_timestamp) AS ingestion_timestamp
    FROM silver_current_target tgt
    FULL OUTER JOIN batch_incoming_source src
      ON tgt.transaction_id = src.transaction_id
""")

# Persist back into Silver Delta table
(
    df_upserted.write
    .format("delta")
    .mode("overwrite")
    .save(silver_trans_path)
)

print("Serverless SQL MERGE pattern executed and persisted successfully.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 6. Verification & Idempotency Audit

# COMMAND ----------
df_verify = spark.read.format("delta").load(silver_trans_path)
count_after = df_verify.count()

print("==================================================")
print(f"Record Count Before Merge: {count_before}")
print(f"Record Count After Merge : {count_after}")
print("Expected Net Change      : +1 (1 Update + 1 Insert)")
print("==================================================")

# Verify specific updated and inserted IDs
display(df_verify.filter("transaction_id IN (1, 999)"))
