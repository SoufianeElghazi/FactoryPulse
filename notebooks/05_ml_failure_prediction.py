# Databricks notebook source
from pyspark.sql.functions import *

iot_df = spark.read.table("factorypulse.silver.streaming_iot_telemetry")

display(iot_df.limit(10))

# COMMAND ----------

ml_df = (
    iot_df
    .filter(col("temperature").isNotNull())
    .filter(col("vibration").isNotNull())
    .filter(col("pressure").isNotNull())
    .filter(col("rpm").isNotNull())
    .filter(col("power_consumption").isNotNull())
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
        "temperature",
        "vibration",
        "pressure",
        "rpm",
        "power_consumption",
        "health_score",
        "failure_risk_score",
        "failure_label"
    )
)

# COMMAND ----------

pdf = ml_df.toPandas()

features = [
    "temperature",
    "vibration",
    "pressure",
    "rpm",
    "power_consumption",
    "health_score"
]

X = pdf[features]
y = pdf["failure_label"]

# COMMAND ----------

import mlflow
import mlflow.sklearn

from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

# COMMAND ----------

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment("/Workspace/FactoryPulse/experiments/failure_prediction")

# COMMAND ----------

# DBTITLE 1,Cell 6
X_train, X_test, y_train, y_test = train_test_split(
    X,
    y,
    test_size=0.2,
    random_state=42,
    stratify=y
)

pipeline = Pipeline([
    ("scaler", StandardScaler()),
    ("model", RandomForestClassifier(
        n_estimators=100,
        max_depth=6,
        random_state=42,
        class_weight="balanced"
    ))
])

with mlflow.start_run(run_name="factorypulse_failure_prediction_rf") as run:
    pipeline.fit(X_train, y_train)

    y_pred = pipeline.predict(X_test)
    y_proba = pipeline.predict_proba(X_test)[:, 1]

    metrics = {
        "accuracy": accuracy_score(y_test, y_pred),
        "precision": precision_score(y_test, y_pred, zero_division=0),
        "recall": recall_score(y_test, y_pred, zero_division=0),
        "f1": f1_score(y_test, y_pred, zero_division=0),
        "roc_auc": roc_auc_score(y_test, y_proba)
    }

    mlflow.log_params({
        "model_type": "RandomForestClassifier",
        "n_estimators": 100,
        "max_depth": 6,
        "features": ",".join(features)
    })

    mlflow.log_metrics(metrics)

    signature = mlflow.models.infer_signature(X_train, pipeline.predict(X_train))
    input_example = X_train.head(5)

    mlflow.sklearn.log_model(
        sk_model=pipeline,
        artifact_path="model",
        registered_model_name="factorypulse.ml.failure_prediction_model",
        signature=signature,
        input_example=input_example
    )

    run_id = run.info.run_id

metrics

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS factorypulse.ml")

# COMMAND ----------

import mlflow.pyfunc

model_uri = "models:/factorypulse.ml.failure_prediction_model/1"
loaded_model = mlflow.pyfunc.load_model(model_uri)

# COMMAND ----------

import pandas as pd
latest_pdf = (
    ml_df
    .limit(10000)
    .toPandas()
)

prediction_features = latest_pdf[features]

latest_pdf["predicted_failure"] = loaded_model.predict(prediction_features)
latest_pdf["prediction_timestamp"] = pd.Timestamp.utcnow()

# COMMAND ----------

sk_model = mlflow.sklearn.load_model(model_uri)

latest_pdf["failure_probability"] = sk_model.predict_proba(prediction_features)[:, 1]

# COMMAND ----------

predictions_sdf = spark.createDataFrame(latest_pdf)

predictions_sdf.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("factorypulse.ml.machine_failure_predictions")

# COMMAND ----------

