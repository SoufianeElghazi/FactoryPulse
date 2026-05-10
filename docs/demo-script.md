# FactoryPulse Demo Script

## 1. Introduction

FactoryPulse is an intelligent manufacturing analytics platform designed to simulate how a modern data team can monitor factory operations, detect machine risk, and predict failures using Azure Databricks and Azure-native services.

All data used in this demo is synthetic due to confidentiality constraints.

## 2. Architecture Overview

The solution uses a medallion architecture:
- Bronze for raw ingestion
- Silver for cleaned and enriched telemetry
- Gold for business KPIs and dashboard-ready views

## 3. Batch Pipeline

Synthetic manufacturing datasets are generated locally and uploaded into Azure Data Lake Gen2. Databricks notebooks process the data through Bronze, Silver, and Gold layers.

## 4. Streaming Pipeline

A local Python IoT simulator sends machine telemetry events to Azure Event Hubs. Databricks Structured Streaming consumes these events and stores them as Delta tables governed by Unity Catalog.

## 5. Dashboard Layer
![Dashboard](/architecture/dashboard.png)

Databricks AI/BI Dashboards visualize:
- machine health
- critical alerts
- live risk monitoring
- operational trends
- predictive maintenance outputs

## 6. ML Layer

A Random Forest model is trained using machine telemetry features. MLflow tracks experiments and registers the model. Batch inference generates failure probabilities for machines.

## 7. Conclusion

FactoryPulse demonstrates a production-style data platform covering batch processing, real-time streaming, analytics engineering, governance, and MLOps.