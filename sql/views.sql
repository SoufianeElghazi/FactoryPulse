CREATE OR REPLACE VIEW factorypulse.gold.vw_failure_risk AS
SELECT
    machine_id,
    timestamp,
    temperature,
    vibration,
    pressure,
    failure_risk_score,
    health_score
FROM factorypulse.gold.failure_risk_kpi;

CREATE OR REPLACE VIEW factorypulse.gold.vw_daily_operations AS
SELECT
    event_date,
    active_machines,
    avg_temperature,
    avg_vibration,
    global_health_score,
    total_temperature_alerts,
    total_vibration_alerts
FROM factorypulse.gold.daily_operations_kpi;

CREATE OR REPLACE VIEW factorypulse.gold.vw_machine_health AS
SELECT
    machine_id,
    event_date,
    avg_health_score,
    avg_failure_risk,
    machine_status,
    temperature_alerts,
    vibration_alerts,
    pressure_alerts
FROM factorypulse.gold.machine_health_kpi;

CREATE OR REPLACE VIEW factorypulse.silver.vw_live_machine_risk AS
SELECT
    machine_id,
    event_timestamp,
    temperature,
    vibration,
    pressure,
    rpm,
    power_consumption,
    failure_risk_score,
    health_score,
    machine_status,
    temperature_alert,
    vibration_alert,
    pressure_alert
FROM factorypulse.silver.streaming_iot_telemetry;

CREATE OR REPLACE VIEW factorypulse.ml.vw_model_monitoring AS
SELECT
    DATE(prediction_timestamp) AS prediction_date,
    COUNT(*) AS scored_machines,
    ROUND(AVG(failure_probability), 4) AS avg_failure_probability,
    SUM(CASE WHEN failure_probability >= 0.7 THEN 1 ELSE 0 END) AS high_risk_machines,
    SUM(CASE WHEN predicted_failure = 1 THEN 1 ELSE 0 END) AS predicted_failures
FROM factorypulse.ml.machine_failure_predictions
GROUP BY DATE(prediction_timestamp);

CREATE OR REPLACE VIEW factorypulse.ml.vw_machine_failure_predictions AS
SELECT
    machine_id,
    temperature,
    vibration,
    pressure,
    rpm,
    power_consumption,
    health_score,
    failure_risk_score,
    predicted_failure,
    failure_probability,
    prediction_timestamp
FROM factorypulse.ml.machine_failure_predictions;