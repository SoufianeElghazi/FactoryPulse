# Databricks notebook source
import pandas as pd
import mlflow
import mlflow.sklearn

from pyspark.sql.functions import *

mlflow.set_registry_uri("databricks-uc")

model_uri = "models:/factorypulse.ml.failure_prediction_model/1"
model = mlflow.sklearn.load_model(model_uri)

features_sdf = spark.read.table("factorypulse.ml.machine_failure_features")

latest_sdf = (
    features_sdf
    .dropDuplicates(["machine_id"])
)

pdf = latest_sdf.toPandas()

feature_cols = [
    "temperature",
    "vibration",
    "pressure",
    "rpm",
    "power_consumption",
    "health_score"
]

X = pdf[feature_cols]

pdf["predicted_failure"] = model.predict(X)
pdf["failure_probability"] = model.predict_proba(X)[:, 1]
pdf["prediction_timestamp"] = pd.Timestamp.utcnow()

predictions_sdf = spark.createDataFrame(pdf)

predictions_sdf.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("factorypulse.ml.machine_failure_predictions")

# COMMAND ----------

