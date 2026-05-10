# Databricks notebook source
storage_account_name = "stfactorypulse001"
storage_account_key = "YOUR KEY"

spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net",
    storage_account_key
)

# COMMAND ----------

from pyspark.sql.functions import *

silver_path = "abfss://silver@stfactorypulse001.dfs.core.windows.net"

iot_df = spark.read.format("delta").load(
    f"{silver_path}/iot_telemetry"
)

display(iot_df.limit(5))

# COMMAND ----------

machine_health_kpi = (
    iot_df
    .groupBy("machine_id", "event_date")
    .agg(
        round(avg("health_score"), 2).alias("avg_health_score"),
        sum("temperature_alert").alias("temperature_alerts"),
        sum("vibration_alert").alias("vibration_alerts"),
        sum("pressure_alert").alias("pressure_alerts"),
        round(avg("failure_risk_score"), 2).alias("avg_failure_risk")
    )
)

# COMMAND ----------

machine_health_kpi = (
    machine_health_kpi
    .withColumn(
        "machine_status",
        when(col("avg_health_score") >= 90, "HEALTHY")
        .when(col("avg_health_score") >= 70, "WARNING")
        .otherwise("CRITICAL")
    )
)

# COMMAND ----------

daily_operations_kpi = (
    iot_df
    .groupBy("event_date")
    .agg(
        countDistinct("machine_id").alias("active_machines"),
        round(avg("temperature"), 2).alias("avg_temperature"),
        round(avg("vibration"), 2).alias("avg_vibration"),
        round(avg("health_score"), 2).alias("global_health_score"),
        sum("temperature_alert").alias("total_temperature_alerts"),
        sum("vibration_alert").alias("total_vibration_alerts")
    )
)

# COMMAND ----------

failure_risk_kpi = (
    iot_df
    .filter(col("failure_risk_score") > 0.6)
    .select(
        "machine_id",
        "timestamp",
        "temperature",
        "vibration",
        "pressure",
        "failure_risk_score",
        "health_score"
    )
)

# COMMAND ----------

gold_path = "abfss://gold@stfactorypulse001.dfs.core.windows.net"

# COMMAND ----------

machine_health_kpi.write.format("delta") \
    .mode("overwrite") \
    .save(f"{gold_path}/machine_health_kpi")

# COMMAND ----------

daily_operations_kpi.write.format("delta") \
    .mode("overwrite") \
    .save(f"{gold_path}/daily_operations_kpi")

# COMMAND ----------

failure_risk_kpi.write.format("delta") \
    .mode("overwrite") \
    .save(f"{gold_path}/failure_risk_kpi")

# COMMAND ----------

gold_df = spark.read.format("delta").load(
    f"{gold_path}/machine_health_kpi"
)

display(gold_df.limit(10))

# COMMAND ----------

