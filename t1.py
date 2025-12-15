"""
Run-Dry Script for Customer Sales ETL
-------------------------------------
This script ONLY checks whether each ingestion, validation,
dimension, and fact script path exists.

Usage:
    python run_dry_etl.py
"""

import platform
import os
from pathlib import Path

# -------------------------------
# Dynamically set AIRFLOW_HOME
# -------------------------------
if platform.system() == "Windows":
    AIRFLOW_HOME = r"C:\Users\DELL\IdeaProjects\CustomerSalesAnalytics\airflow_dag"
else:
    AIRFLOW_HOME = "/opt/airflow"

print(f"\nUsing AIRFLOW_HOME = {AIRFLOW_HOME}\n")

# -------------------------------
# Define all script paths
# -------------------------------
INGEST_PATHS = [
    os.path.join(AIRFLOW_HOME, "ingestion", "ingest_customers.py"),
    os.path.join(AIRFLOW_HOME, "ingestion", "ingest_orderItems.py"),
    os.path.join(AIRFLOW_HOME, "ingestion", "ingest_Orders.py"),
    os.path.join(AIRFLOW_HOME, "ingestion", "ingest_products.py"),
    os.path.join(AIRFLOW_HOME, "ingestion", "ingest_stores.py"),
]

VALIDATE_PATH = os.path.join(AIRFLOW_HOME, "validate_data", "validate_data.py")

DIMENSION_PATHS = [
    os.path.join(AIRFLOW_HOME, "Dimensions", "Dim_Customers.py"),
    os.path.join(AIRFLOW_HOME, "Dimensions", "Dim_orderItems.py"),
    os.path.join(AIRFLOW_HOME, "Dimensions", "Dim_Orders.py"),
    os.path.join(AIRFLOW_HOME, "Dimensions", "Dim_Products.py"),
    os.path.join(AIRFLOW_HOME, "Dimensions", "Dim_Stores.py"),
]

FACT_PATHS = [
    os.path.join(AIRFLOW_HOME, "Facts", "fact_customerSales.py"),
    os.path.join(AIRFLOW_HOME, "Facts", "fact_dailySalesSummary.py"),
    os.path.join(AIRFLOW_HOME, "Facts", "fact_sales.py"),
]

ALL_SCRIPTS = {
    "Ingestion": INGEST_PATHS,
    "Validation": [VALIDATE_PATH],
    "Dimensions": DIMENSION_PATHS,
    "Facts": FACT_PATHS,
}

# -------------------------------
# Helper function: check file path
# -------------------------------
def check_path(script_path):
    script_path = Path(script_path)

    if script_path.exists():
        print(f"✅ Exists: {script_path}")
    else:
        print(f"❌ NOT FOUND: {script_path}")

# -------------------------------
# Run Dry Path Check
# -------------------------------
if __name__ == "__main__":

    print("\n========== RUN-DRY PATH CHECK ==========\n")

    # 1. Ingestion
    print("\n===== Checking Ingestion Script Paths =====")
    for p in ALL_SCRIPTS["Ingestion"]:
        check_path(p)

    # 2. Validation
    print("\n===== Checking Validation Script Path =====")
    check_path(ALL_SCRIPTS["Validation"][0])

    # 3. Dimensions
    print("\n===== Checking Dimension Script Paths =====")
    for p in ALL_SCRIPTS["Dimensions"]:
        check_path(p)




# 4. Facts
    print("\n===== Checking Fact Script Paths =====")
    for p in ALL_SCRIPTS["Facts"]:
        check_path(p)

    print("\n========== RUN-DRY PATH CHECK COMPLETED ==========\n")
import secrets
print(secrets.token_urlsafe(32))


