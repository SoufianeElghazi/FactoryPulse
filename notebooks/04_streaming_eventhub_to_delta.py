# Databricks notebook source
# MAGIC %pip install azure-eventhub
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS factorypulse.bronze")

spark.sql("CREATE VOLUME IF NOT EXISTS factorypulse.bronze.checkpoints")

# COMMAND ----------

event_hub_connection_string = "Endpoint=sb://YOUR CONNECTION STRING"
event_hub_name = "evh-iot-telemetry"

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

eh_namespace = "evhns-factorypulse-dev"
eh_name = "evh-iot-telemetry"
sas_key_name = "factorypulse-policy"
sas_key = "YOUR KEY"


eventhub_connection_string = (
    f"Endpoint=sb://{eh_namespace}.servicebus.windows.net/;"
    f"SharedAccessKeyName={sas_key_name};"
    f"SharedAccessKey={sas_key}"
)

kafka_options = {
    "kafka.bootstrap.servers": f"{eh_namespace}.servicebus.windows.net:9093",
    "subscribe": eh_name,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        'username="$ConnectionString" '
        f'password="{eventhub_connection_string}";'
    ),
    "startingOffsets": "latest",
    "failOnDataLoss": "false"
}

# COMMAND ----------

raw_stream_df = (
    spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .load()
)

display(
    raw_stream_df.selectExpr("CAST(value AS STRING) AS message"),
    checkpointLocation="/Volumes/factorypulse/bronze/checkpoints/eventhub_debug_v7"
)

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

schema = StructType([
    StructField("event_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("machine_id", StringType()),
    StructField("temperature", DoubleType()),
    StructField("vibration", DoubleType()),
    StructField("pressure", DoubleType()),
    StructField("rpm", IntegerType()),
    StructField("power_consumption", DoubleType()),
    StructField("failure_risk_score", DoubleType()),
    StructField("is_anomaly", BooleanType()),
    StructField("source", StringType())
])

raw_stream_df = (
    spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .load()
)

bronze_stream_df = (
    raw_stream_df
    .selectExpr("CAST(value AS STRING) AS json_payload")
    .select(from_json(col("json_payload"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_timestamp", to_timestamp("timestamp"))
    .withColumn("ingestion_timestamp", current_timestamp())
)

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS factorypulse.bronze")

# COMMAND ----------

bronze_query = (
    bronze_stream_df.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        "/Volumes/factorypulse/bronze/checkpoints/bronze_iot_stream_v1"
    )
    .trigger(processingTime="30 seconds")
    .toTable("factorypulse.bronze.streaming_iot_telemetry")
)

# COMMAND ----------

bronze_query.stop()

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS factorypulse.silver")

# COMMAND ----------

bronze_table_stream = (
    spark.readStream
    .table("factorypulse.bronze.streaming_iot_telemetry")
)

# COMMAND ----------

silver_stream_df = (
    bronze_table_stream
    .dropDuplicates(["event_id"])
    .filter(col("machine_id").isNotNull())
    .filter(col("event_timestamp").isNotNull())
    .filter(col("temperature").between(0, 200))
    .filter(col("vibration").between(0, 20))
    .filter(col("pressure").between(0, 300))
    .withColumn("temperature_alert", when(col("temperature") > 100, 1).otherwise(0))
    .withColumn("vibration_alert", when(col("vibration") > 4, 1).otherwise(0))
    .withColumn("pressure_alert", when(col("pressure") > 130, 1).otherwise(0))
    .withColumn(
        "health_score",
        round(
            lit(100)
            - col("temperature_alert") * 20
            - col("vibration_alert") * 30
            - col("pressure_alert") * 20
            - col("failure_risk_score") * 30,
            2
        )
    )
    .withColumn(
        "machine_status",
        when(col("health_score") >= 90, "HEALTHY")
        .when(col("health_score") >= 70, "WARNING")
        .otherwise("CRITICAL")
    )
)

# COMMAND ----------

silver_query = (
    silver_stream_df.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        "/Volumes/factorypulse/bronze/checkpoints/silver_iot_stream_v1"
    )
    .trigger(processingTime="30 seconds")
    .toTable("factorypulse.silver.streaming_iot_telemetry")
)

# COMMAND ----------

silver_query.stop()

# COMMAND ----------

