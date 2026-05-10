# Databricks notebook source
from pyspark.sql.functions import *

spark.sql("CREATE SCHEMA IF NOT EXISTS factorypulse.ml")

iot_df = spark.read.table("factorypulse.silver.streaming_iot_telemetry")

features_df = (
    iot_df
    .filter(col("machine_id").isNotNull())
    .filter(col("event_timestamp").isNotNull())
    .withColumn("event_date", to_date("event_timestamp"))
    .withColumn("event_hour", hour("event_timestamp"))
    .withColumn(
        "failure_label",
        when(
            (col("failure_risk_score") >= 0.7) |
            (col("temperature") > 105) |
            (col("vibration") > 4.5),
            1
        ).otherwise(0)
    )
    .select(
        "machine_id",
        "event_timestamp",
        "event_date",
        "event_hour",
        "temperature",
        "vibration",
        "pressure",
        "rpm",
        "power_consumption",
        "health_score",
        "temperature_alert",
        "vibration_alert",
        "pressure_alert",
        "failure_risk_score",
        "failure_label"
    )
)

features_df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("factorypulse.ml.machine_failure_features")

# COMMAND ----------

