%md
# FactoryPulse Executive Manufacturing Intelligence

FactoryPulse Executive Manufacturing Intelligence is an executive dashboard for monitoring manufacturing performance, operational health, machine risk, and predictive maintenance outcomes across the factory fleet. It combines operational telemetry, machine health indicators, alert trends, risk scoring, and machine learning predictions into a single cockpit designed for plant leaders, reliability engineers, and operations teams.

The dashboard is organized to support both strategic oversight and operational action. Executives can quickly assess fleet health and alert volume, while maintenance teams can drill into the machines, dates, and model outputs driving elevated risk.

## Dashboard Purpose

This dashboard helps answer six core questions:

1. How healthy is the factory fleet overall?
2. Are operational conditions improving or deteriorating over time?
3. Which machines are currently showing the highest mechanical or modeled failure risk?
4. How are alerts and sensor conditions trending?
5. What is the machine learning model predicting right now?
6. Is the predictive maintenance model stable, and how is its risk output evolving?

## Global Filters

The dashboard includes dashboard-wide filters that apply across compatible pages and widgets:

* **Global Date Range**  
  Filters datasets with an `event_date` field to narrow analysis to a selected operating period.

* **Global Machine Filter**  
  Filters machine-level datasets by `machine_id` to focus analysis on one or more specific assets.

These filters allow users to move from fleet-wide monitoring to targeted machine investigation without leaving the dashboard.

## Pages

### Executive Overview

The Executive Overview page provides a high-level snapshot of factory health and operating stability.

Key visuals include:

* **Active Machines**  
  Shows the number of machines currently represented in the selected time window.

* **Global Health Score**  
  Summarizes average machine health across the fleet.

* **High-Risk Machines**  
  Counts machines with elevated failure risk.

* **Total Alerts**  
  Shows the combined volume of temperature, vibration, and related alert activity.

* **Machine Status Distribution**  
  Breaks the fleet into operational status groups.

* **Health Score Trend**  
  Tracks overall health over time.

* **Failure Risk Trend**  
  Shows whether fleet-level failure risk is rising or falling.

This page is intended for executive review and fast operational posture checks.

### Predictive Maintenance

The Predictive Maintenance page focuses on machine-level risk analysis and model-based failure prediction.

Key visuals include:

* **Risk vs Health Score**  
  Compares machine failure risk against health score to surface problematic machines that combine high risk with low health.

* **Top 10 Critical Machines**  
  Prioritizes the most critical machines for intervention.

* **Risk Heatmap by Machine & Date**  
  Highlights when and where elevated machine risk occurs across time.

#### Machine Learning Failure Prediction Section

This section presents the current model-driven failure risk view.

Key visuals include:

* **Average Failure Probability**  
  Displays the model’s average predicted probability of failure across scored machines.

* **Machines Above 70% Risk**  
  Counts assets above the high-risk threshold.

* **Top 20 Highest-Risk Machines**  
  Provides the ranked action queue for maintenance review.

* **Temperature vs Vibration by Failure Probability**  
  Helps identify combinations of sensor conditions associated with higher predicted failure risk.

* **Failure Probability Distribution**  
  Shows how predicted risk is distributed across the fleet, with a 70% high-risk threshold marker.

* **Average Failure Probability by Machine**  
  Compares predicted failure probability across machines to highlight outliers.

#### MLOps Model Monitoring Section

This section acts as a predictive maintenance model monitoring cockpit, using model monitoring aggregates and machine-level prediction outputs to assess current model behavior and operational implications.

Key visuals include:

* **Avg Failure Probability**  
  The model’s overall risk baseline across scored machines. Higher values indicate broader deterioration in predicted machine condition.

* **High Risk Machines**  
  The number of machines currently exceeding the model’s high-risk threshold.

* **Predicted Failures**  
  The number of machines actively flagged by the model as likely failures.

* **Failure Probability Trend**  
  Tracks average failure probability over prediction dates to monitor movement in model output over time.

* **Machines by Risk Level**  
  Ranks machines by failure probability so maintenance teams can prioritize intervention.

* **Failure Probability Distribution**  
  Shows whether predicted risk is concentrated in a small set of machines or spread more broadly across the fleet.

This section is useful for both reliability operations and model oversight, helping teams distinguish isolated asset issues from broader shifts in model output.

### Operational Monitoring

The Operational Monitoring page focuses on raw operating conditions and alert behavior.

Key visuals include:

* **Sensor Events**
* **Average Temperature**
* **Average Vibration**
* **Temperature Trend**
* **Vibration Trend**
* **Alert Trends**

This page is best used for identifying environmental or mechanical changes that may explain risk movements elsewhere in the dashboard.

### Risk & Alerts

The Risk & Alerts page isolates risk concentration and critical machine conditions.

Key visuals include:

* **Critical Risk Events**
* **Max Failure Risk**
* **High-Risk Machines Count**
* **Risk Band Distribution**
* **High-Risk Machines**

This page supports rapid triage and exception-based monitoring.

## Data Sources

The dashboard combines curated metric-view datasets built from the following sources:

* `factorypulse.gold.vw_daily_operations`
* `factorypulse.gold.vw_machine_health`
* `factorypulse.ml.vw_machine_failure_predictions`
* `factorypulse.ml.machine_failure_predictions`
* `factorypulse.ml.vw_model_monitoring`

Derived dashboard datasets support specific use cases such as:

* daily operations trending
* machine health aggregation
* risk signal analysis
* top critical machine ranking
* high-risk machine monitoring
* ML failure prediction analysis
* MLOps model monitoring

## Intended Audience

This dashboard is designed for:

* plant executives
* operations leaders
* maintenance managers
* reliability engineers
* predictive maintenance and MLOps stakeholders

## Recommended Usage

Use the dashboard in the following order for fastest interpretation:

1. Start on **Executive Overview** to assess overall factory condition.
2. Move to **Risk & Alerts** to identify whether risk is concentrated or widespread.
3. Use **Predictive Maintenance** to prioritize machine intervention.
4. Review the **MLOps Model Monitoring** section to evaluate whether model outputs are stable and operationally credible.
5. Apply global filters to investigate specific time periods or machines.

## Notes

* Metrics and rankings are filter-sensitive where compatible dimensions exist.
* Machine-level widgets are especially useful when used with the global machine filter.
* The MLOps section complements, rather than replaces, the main predictive maintenance section by providing a monitoring-oriented view of model behavior.