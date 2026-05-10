# FactoryPulse
![Architecture](architecture/architecture.png)

FactoryPulse is an intelligent manufacturing analytics platform built on Azure Databricks, Azure Data Lake Gen2, Azure Event Hubs, Delta Lake, Unity Catalog, MLflow, and Databricks AI/BI Dashboards.

The platform simulates confidential manufacturing telemetry using synthetic data and demonstrates batch processing, real-time streaming, medallion architecture, predictive maintenance, and MLOps workflows.

## Business Problem

Manufacturing operations often suffer from fragmented machine telemetry, delayed reporting, limited predictive maintenance, and weak operational visibility.

FactoryPulse solves this by centralizing machine, production, quality, supplier, and maintenance data into a governed lakehouse architecture and generating actionable operational intelligence.

## Architecture
![Solution Design](architecture/solutionDesign.png)


```text
Synthetic Data Generator
        ↓
Azure Data Lake Gen2
        ↓
Databricks Bronze Layer
        ↓
Databricks Silver Layer
        ↓
Databricks Gold KPI Layer
        ↓
Databricks SQL Views
        ↓
AI/BI Dashboards
```
```text
Local IoT Simulator
        ↓
Azure Event Hubs
        ↓
Databricks Structured Streaming
        ↓
Unity Catalog Delta Tables
        ↓
Live Risk Dashboard
```
```text
Silver Features
        ↓
MLflow Training
        ↓
Unity Catalog Model Registry
        ↓
Batch Inference
        ↓
Prediction Monitoring Dashboard
```