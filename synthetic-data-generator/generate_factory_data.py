import pandas as pd
import numpy as np
from faker import Faker
from datetime import datetime, timedelta
import random
import os

fake = Faker()

OUTPUT_DIR = "data/raw"

os.makedirs(OUTPUT_DIR, exist_ok=True)

NUM_MACHINES = 50
NUM_SUPPLIERS = 20
NUM_PRODUCTS = 30
NUM_DAYS = 30

# ---------------------------------------------------
# MACHINES
# ---------------------------------------------------

machine_types = [
    "Injection Molder",
    "Assembly Robot",
    "CNC Machine",
    "Packaging Machine",
    "Press Machine"
]

plants = ["PLANT-A", "PLANT-B", "PLANT-C"]

machines = []

for i in range(NUM_MACHINES):
    machines.append({
        "machine_id": f"MCH-{1000+i}",
        "machine_type": random.choice(machine_types),
        "plant_id": random.choice(plants),
        "installation_date": fake.date_between(
            start_date="-5y",
            end_date="-1y"
        ),
        "status": random.choice(["ACTIVE", "MAINTENANCE"]),
        "manufacturer": fake.company(),
        "maintenance_cycle_days": random.choice([30, 60, 90])
    })

machines_df = pd.DataFrame(machines)
machines_df.to_parquet(
    f"{OUTPUT_DIR}/machines.parquet",
    index=False
)

print("Machines generated")

# ---------------------------------------------------
# IOT TELEMETRY
# ---------------------------------------------------

telemetry = []

start_time = datetime.now() - timedelta(days=NUM_DAYS)

for machine in machines:
    current_time = start_time

    for _ in range(NUM_DAYS * 24):

        base_temp = random.uniform(60, 90)
        vibration = random.uniform(0.2, 1.5)
        pressure = random.uniform(80, 120)

        failure_risk = 0

        # anomaly injection
        if random.random() < 0.03:
            base_temp += random.uniform(20, 40)
            vibration += random.uniform(2, 5)
            failure_risk = random.uniform(0.7, 0.99)

        telemetry.append({
            "timestamp": current_time,
            "machine_id": machine["machine_id"],
            "temperature": round(base_temp, 2),
            "vibration": round(vibration, 2),
            "pressure": round(pressure, 2),
            "rpm": random.randint(1000, 5000),
            "power_consumption": round(random.uniform(20, 100), 2),
            "failure_risk_score": round(failure_risk, 2)
        })

        current_time += timedelta(hours=1)

telemetry_df = pd.DataFrame(telemetry)
telemetry_df.to_parquet(
    f"{OUTPUT_DIR}/iot_telemetry.parquet",
    index=False
)

print("Telemetry generated")

# ---------------------------------------------------
# SUPPLIERS
# ---------------------------------------------------

suppliers = []

for i in range(NUM_SUPPLIERS):
    suppliers.append({
        "supplier_id": f"SUP-{100+i}",
        "supplier_name": fake.company(),
        "country": fake.country(),
        "quality_score": round(random.uniform(70, 100), 2)
    })

suppliers_df = pd.DataFrame(suppliers)
suppliers_df.to_parquet(
    f"{OUTPUT_DIR}/suppliers.parquet",
    index=False
)

print("Suppliers generated")

# ---------------------------------------------------
# DELIVERIES
# ---------------------------------------------------

deliveries = []

for i in range(1000):

    expected = fake.date_time_between(
        start_date="-30d",
        end_date="now"
    )

    delay = random.choice([0, 0, 0, 2, 5, 10, 24])

    actual = expected + timedelta(hours=delay)

    deliveries.append({
        "delivery_id": f"DEL-{10000+i}",
        "supplier_id": random.choice(
            suppliers_df["supplier_id"].tolist()
        ),
        "material_id": f"MAT-{random.randint(100,300)}",
        "expected_delivery_date": expected,
        "actual_delivery_date": actual,
        "delay_hours": delay,
        "quality_score": round(random.uniform(70, 100), 2)
    })

deliveries_df = pd.DataFrame(deliveries)
deliveries_df.to_parquet(
    f"{OUTPUT_DIR}/deliveries.parquet",
    index=False
)

print("Deliveries generated")

# ---------------------------------------------------
# MAINTENANCE LOGS
# ---------------------------------------------------

maintenance_logs = []

for i in range(500):

    maintenance_logs.append({
        "maintenance_id": f"MAIN-{1000+i}",
        "machine_id": random.choice(
            machines_df["machine_id"].tolist()
        ),
        "maintenance_type": random.choice([
            "Preventive",
            "Corrective",
            "Emergency"
        ]),
        "failure_reason": random.choice([
            "Overheating",
            "Bearing Failure",
            "Sensor Fault",
            "Hydraulic Leak"
        ]),
        "repair_duration_hours": round(
            random.uniform(1, 12),
            2
        ),
        "technician": fake.name(),
        "cost": round(random.uniform(100, 5000), 2)
    })

maintenance_df = pd.DataFrame(maintenance_logs)
maintenance_df.to_parquet(
    f"{OUTPUT_DIR}/maintenance_logs.parquet",
    index=False
)

print("Maintenance logs generated")

# ---------------------------------------------------
# QUALITY INSPECTIONS
# ---------------------------------------------------

quality = []

for i in range(1000):

    severity = random.choice([
        "LOW",
        "MEDIUM",
        "HIGH"
    ])

    quality.append({
        "inspection_id": f"Q-{10000+i}",
        "batch_id": f"BATCH-{random.randint(1000,5000)}",
        "defect_type": random.choice([
            "Surface Defect",
            "Alignment Issue",
            "Crack",
            "Electrical Fault"
        ]),
        "severity": severity,
        "detected_at": fake.date_time_between(
            start_date="-30d",
            end_date="now"
        ),
        "root_cause": random.choice([
            "Temperature",
            "Supplier Material",
            "Operator Error",
            "Machine Calibration"
        ])
    })

quality_df = pd.DataFrame(quality)
quality_df.to_parquet(
    f"{OUTPUT_DIR}/quality_inspections.parquet",
    index=False
)

print("Quality inspections generated")

print("ALL DATASETS GENERATED SUCCESSFULLY")