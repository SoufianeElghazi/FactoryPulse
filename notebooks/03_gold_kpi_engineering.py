# Databricks notebook source
storage_account_name = "stfactorypulse001"
storage_account_key = "YOUR KEY"

spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net",
    storage_account_key
)

# COMMAND ----------

bronze_path = "abfss://bronze@stfactorypulse001.dfs.core.windows.net/delta"

iot_df = spark.read.format("delta").load(
    f"{bronze_path}/iot_telemetry"
)

display(iot_df.limit(5))

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

iot_clean_df = (
    iot_df
    .dropDuplicates()
    .filter(col("temperature").isNotNull())
    .filter(col("vibration").isNotNull())
    .filter(col("pressure").isNotNull())
    .filter(col("rpm") > 0)
)

# COMMAND ----------

iot_enriched_df = (
    iot_clean_df
    .withColumn(
        "temperature_alert",
        when(col("temperature") > 100, 1).otherwise(0)
    )
    .withColumn(
        "vibration_alert",
        when(col("vibration") > 4, 1).otherwise(0)
    )
    .withColumn(
        "pressure_alert",
        when(col("pressure") > 130, 1).otherwise(0)
    )
)

# COMMAND ----------

iot_scored_df = (
    iot_enriched_df
    .withColumn(
        "health_score",
        round(
            lit(100)
            - (col("temperature_alert") * 20)
            - (col("vibration_alert") * 30)
            - (col("pressure_alert") * 20)
            - (col("failure_risk_score") * 30),
            2
        )
    )
)

# COMMAND ----------

iot_time_df = (
    iot_scored_df
    .withColumn("event_date", to_date(col("timestamp")))
    .withColumn("event_year", year(col("timestamp")))
    .withColumn("event_month", month(col("timestamp")))
    .withColumn("event_day", dayofmonth(col("timestamp")))
    .withColumn("event_hour", hour(col("timestamp")))
)

# COMMAND ----------

silver_path = "abfss://silver@stfactorypulse001.dfs.core.windows.net"

iot_time_df.write.format("delta") \
    .mode("overwrite") \
    .partitionBy("event_year", "event_month") \
    .save(f"{silver_path}/iot_telemetry")

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

spark.sql(f"""
OPTIMIZE delta.`{silver_path}/iot_telemetry`
""")

# COMMAND ----------

silver_iot_df = spark.read.format("delta").load(
    f"{silver_path}/iot_telemetry"
)

display(silver_iot_df.limit(10))

# COMMAND ----------

from pyspark.sql.functions import *

silver_path = "abfss://silver@stfactorypulse001.dfs.core.windows.net"
gold_path = "abfss://gold@stfactorypulse001.dfs.core.windows.net"

iot_df = spark.read.format("delta").load(
    f"{silver_path}/iot_telemetry"
)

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
    .withColumn(
        "machine_status",
        when(col("avg_health_score") >= 90, "HEALTHY")
        .when(col("avg_health_score") >= 70, "WARNING")
        .otherwise("CRITICAL")
    )
)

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

machine_health_kpi.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{gold_path}/machine_health_kpi")

daily_operations_kpi.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{gold_path}/daily_operations_kpi")

failure_risk_kpi.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{gold_path}/failure_risk_kpi")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS factorypulse
# MAGIC MANAGED LOCATION 'abfss://gold@stfactorypulse001.dfs.core.windows.net/catalog_managed';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS factorypulse.gold;

# COMMAND ----------

from pyspark.sql.functions import *

silver_path = "abfss://silver@stfactorypulse001.dfs.core.windows.net"
gold_path = "abfss://gold@stfactorypulse001.dfs.core.windows.net"

iot_df = spark.read.format("delta").load(
    f"{silver_path}/iot_telemetry"
)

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
    .withColumn(
        "machine_status",
        when(col("avg_health_score") >= 90, "HEALTHY")
        .when(col("avg_health_score") >= 70, "WARNING")
        .otherwise("CRITICAL")
    )
)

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

spark.sql("USE CATALOG factorypulse")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

machine_health_kpi.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("factorypulse.gold.machine_health_kpi")

daily_operations_kpi.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("factorypulse.gold.daily_operations_kpi")

failure_risk_kpi.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("factorypulse.gold.failure_risk_kpi")