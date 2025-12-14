from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.sensors.filesystem import FileSensor
from datetime import datetime
import os
import runpy
from pyspark.sql import SparkSession
from py4j.java_gateway import java_import

# -----------------------------
# Paths inside the container
# -----------------------------
INGESTION_DIR = "/opt/airflow/ingestion"
VALIDATION_DIR = "/opt/airflow/validate_data"
DIM_DIR = "/opt/airflow/Dimensions"
FACT_DIR = "/opt/airflow/Facts"

# -----------------------------
# Spark initialization
# -----------------------------
spark = SparkSession.builder.appName("AirflowETL").getOrCreate()

# Set S3 credentials from environment
spark._jsc.hadoopConfiguration().set("fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", ""))
spark._jsc.hadoopConfiguration().set("fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", ""))
spark._jsc.hadoopConfiguration().set("fs.s3a.endpoint", "s3.amazonaws.com")
spark._jsc.hadoopConfiguration().set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

# -----------------------------
# Utility functions
# -----------------------------
def run_script(path):
    if not os.path.exists(path):
        raise FileNotFoundError(f"Missing script: {path}")
    runpy.run_path(path, run_name="__main__")

def check_s3_path(path):
    """
    Raise FileNotFoundError if S3 path does not exist.
    """
    if path.startswith("s3://"):
        sc = spark.sparkContext
        java_import(sc._jvm, "org.apache.hadoop.fs.Path")
        fs = sc._jvm.org.apache.hadoop.fs.FileSystem.get(sc._jsc.hadoopConfiguration())
        if not fs.exists(sc._jvm.Path(path)):
            raise FileNotFoundError(f"S3 path does not exist: {path}")
    else:
        if not os.path.exists(path):
            raise FileNotFoundError(f"Local path does not exist: {path}")

# -----------------------------
# Default DAG args
# -----------------------------
default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "retries": 0,
}

# -----------------------------
# DAG definition
# -----------------------------
with DAG(
        "customer_sales_etl",
        schedule_interval="@daily",
        default_args=default_args,
        catchup=False,
) as dag:

    # All scripts with paths
    scripts = {
        "ingest_customers": f"{INGESTION_DIR}/ingest_customers.py",
        "ingest_orders": f"{INGESTION_DIR}/ingest_Orders.py",
        "ingest_items": f"{INGESTION_DIR}/ingest_orderitems.py",
        "ingest_stores": f"{INGESTION_DIR}/ingest_stores.py",
        "ingest_products": f"{INGESTION_DIR}/ingest_products.py",
        "validate_data": f"{VALIDATION_DIR}/validate_data.py",
        "dim_customers": f"{DIM_DIR}/Dim_Customers.py",
        "dim_orders": f"{DIM_DIR}/Dim_Orders.py",
        "dim_items": f"{DIM_DIR}/Dim_orderItems.py",
        "dim_stores": f"{DIM_DIR}/Dim_Stores.py",
        "dim_products": f"{DIM_DIR}/Dim_Products.py",
        "fact_sales": f"{FACT_DIR}/fact_sales.py",
        "fact_customer": f"{FACT_DIR}/fact_customerSales.py",
        "fact_daily": f"{FACT_DIR}/fact_dailySalesSummary.py",
    }

    # -----------------------------
    # Pre-flight check for all paths
    # -----------------------------
    def pre_flight_check():
        for name, path in scripts.items():
            check_s3_path(path)
        print("All paths exist!")

    preflight_task = PythonOperator(
        task_id="preflight_check",
        python_callable=pre_flight_check,
    )

    # -----------------------------
    # RAW ingestion group
    # -----------------------------
    with TaskGroup("RAW") as RAW:
        PythonOperator(task_id="customers", python_callable=run_script, op_args=[scripts["ingest_customers"]])
        PythonOperator(task_id="orders", python_callable=run_script, op_args=[scripts["ingest_orders"]])
        PythonOperator(task_id="items", python_callable=run_script, op_args=[scripts["ingest_items"]])
        PythonOperator(task_id="stores", python_callable=run_script, op_args=[scripts["ingest_stores"]])
        PythonOperator(task_id="products", python_callable=run_script, op_args=[scripts["ingest_products"]])

    # -----------------------------
    # STAGE validation group
    # -----------------------------
    with TaskGroup("STAGE") as STAGE:
        PythonOperator(task_id="validate", python_callable=run_script, op_args=[scripts["validate_data"]])

    # -----------------------------
    # DIMENSION tables group
    # -----------------------------
    with TaskGroup("DIM") as DIM:
        PythonOperator(task_id="dim_customers", python_callable=run_script, op_args=[scripts["dim_customers"]])
        PythonOperator(task_id="dim_orders", python_callable=run_script, op_args=[scripts["dim_orders"]])
        PythonOperator(task_id="dim_items", python_callable=run_script, op_args=[scripts["dim_items"]])
        PythonOperator(task_id="dim_stores", python_callable=run_script, op_args=[scripts["dim_stores"]])
        PythonOperator(task_id="dim_products", python_callable=run_script, op_args=[scripts["dim_products"]])

    # -----------------------------
    # FACT tables group
    # -----------------------------
    with TaskGroup("FACT") as FACT:
        PythonOperator(task_id="sales", python_callable=run_script, op_args=[scripts["fact_sales"]])
        PythonOperator(task_id="customer", python_callable=run_script, op_args=[scripts["fact_customer"]])
        PythonOperator(task_id="daily", python_callable=run_script, op_args=[scripts["fact_daily"]])

    # -----------------------------
    # DAG order
    # -----------------------------
    preflight_task >> RAW >> STAGE >> DIM >> FACT
