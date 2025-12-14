# Customer Sales Analytics – End-to-End Data Engineering Project

## 🚀 Project Overview

This project demonstrates a **production-style, end-to-end data engineering pipeline** for customer sales analytics using **Apache Spark, Delta Lake, AWS S3, and Apache Airflow**.

The pipeline ingests raw JSON data, performs validation, builds **Slowly Changing Dimensions (SCD Type 2)**, and generates **analytics-ready fact tables**. Orchestration is handled via **Airflow DAGs** with clear stage separation and dependency management.

This project is designed to mirror **real-world data warehouse architectures** used in modern cloud data platforms.

---

## 🏗️ Architecture Overview

**Flow:**

```
S3 Raw Data
   ↓
Spark Ingestion Jobs
   ↓
Staging (Parquet)
   ↓
Data Validation
   ↓
Delta Lake Dimensions (SCD2)
   ↓
Delta Lake Fact Tables
   ↓
Analytics / BI Ready Data
```

**Core Layers**

* **Raw Layer** – JSON,TEXT,PARQUET files stored in S3
* **Staging Layer** – Cleaned & standardized parquet data
* **Dimension Layer** – Delta tables with SCD Type 2
* **Fact Layer** – Aggregated analytical fact tables

---

## ⚙️ Technology Stack

* **Apache Spark (PySpark)** – Distributed data processing
* **Delta Lake** – ACID transactions & SCD2 handling
* **Apache Airflow** – Workflow orchestration
* **AWS S3** – Data lake storage
* **Python** – ETL logic

---

## 🔁 Orchestration with Airflow

The pipeline is orchestrated using **Apache Airflow** with logical task grouping:

* **RAW** – Ingest customer, orders, order items, stores, and products
* **STAGE** – Data validation & quality checks
* **DIM** – Build dimension tables with SCD Type 2
* **FACT** – Generate analytical fact tables

Each Spark job is submitted independently, ensuring:

* Fault isolation
* Retry capability
* Clear observability

---

## 📦 Data Modeling

### Dimension Tables

* `dim_customers`
* `dim_orders`
* `dim_products`
* `dim_stores`
* `dim_order_items` (SCD Type 2)

**SCD2 Columns:**

* `effective_from`
* `effective_to`
* `is_active`

### Fact Tables

* `fact_sales` – Sales metrics by product & store
* `fact_customer_sales` – Customer-level aggregation
* `fact_daily_sales_summary` – Daily sales KPIs

---

## 🧠 Key Engineering Concepts Implemented

* Slowly Changing Dimensions (Type 2)
* Idempotent Spark jobs
* Modular ETL design
* Data validation before transformation
* Delta Lake merge operations
* Scalable orchestration with Airflow TaskGroups

---

## 🧪 Validation & Quality Checks

* Schema validation on staging data
* Duplicate handling before dimensional loads
* Row count & sample verification after ETL

---

## 📈 Example Metrics Generated

* Total sales amount
* Total quantity sold
* Number of orders
* Customer-level revenue
* Daily sales trends

---

## 🔮 Future Enhancements

* Incremental / CDC-based loading
* Great Expectations for data quality
* BI integration (Power BI / Tableau)
* Partitioned Delta tables
* Monitoring & alerting via Airflow

