# Databricks notebook source
storage_account_name = "stfactorypulse001"
storage_account_key = "YOUR KEY"

spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net",
    storage_account_key
)

# COMMAND ----------

iot_df = spark.read.parquet(
    "abfss://bronze@stfactorypulse001.dfs.core.windows.net/iot_telemetry.parquet"
)

display(iot_df.limit(10))

# COMMAND ----------

iot_df.write.format("delta") \
    .mode("overwrite") \
    .save(
        "abfss://bronze@stfactorypulse001.dfs.core.windows.net/delta/iot_telemetry"
    )

# COMMAND ----------

