# 🌍 Public Health ELT Pipeline on GCP

![GCP](https://img.shields.io/badge/GoogleCloud-%234285F4.svg?style=for-the-badge&logo=google-cloud&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-669DF6.svg?style=for-the-badge&logo=google-cloud&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=Apache%20Airflow&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-003B57?style=for-the-badge&logo=postgresql&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)

## 📌 Project Overview
An end-to-end ELT data pipeline orchestrating the ingestion, transformation, and modeling of **1M+ global public health records**. Built entirely on Google Cloud Platform, this project transforms raw CSV data from Cloud Storage into a heavily optimized, analytics-ready BigQuery reporting layer to analyze chronic disease trends across the top 5 global economies (USA, China, Germany, Japan, and India).

**Business Goal:** Provide BI-ready, standardized datasets that enable analysts to immediately query disease prevalence, mortality rates, and demographic distributions without performing complex, expensive joins.

*(Include your `analytic.png` here: `![Analytics Dashboard](./analytic.png)`)*

---

## 🏗️ Architecture & Pipeline Workflow

This project utilizes a decoupled architecture, separating orchestration logic (Python) from transformation logic (SQL). The pipeline is orchestrated via a self-managed **Apache Airflow** instance hosted on a **GCP Compute Engine VM**.

*(Include your `airflow.png` here: `![Airflow DAG](./airflow.png)`)*

**The ELT Flow:**
1. **Sensor:** Airflow `GCSObjectExistenceSensor` verifies the arrival of raw data.
2. **Ingestion:** `GCSToBigQueryOperator` loads data into the staging layer.
3. **Transformation:** `BigQueryInsertJobOperator` executes templated SQL files from the `/sql` directory to build country-specific tables.
4. **Serving:** Final SQL tasks generate highly optimized reporting views.

---

## 📊 Data Modeling Strategy (Medallion-Style)

The data warehouse is structured to separate raw data from business logic, ensuring auditability and query optimization.

| Layer | BigQuery Dataset | Purpose & Optimization |
| :--- | :--- | :--- |
| **Bronze (Staging)** | `staging_dataset.global_data` | Raw ingestion from GCS. |
| **Silver (Transformed)** | `transformed_dataset.<country>_table` | Domain-focused marts. Filters and organizes data by country to **prevent redundant full-table scans** during ad-hoc analysis. |
| **Gold (Reporting)** | `reporting_dataset.<country>_view` | BI-ready consumption layer. Standardizes column names and strictly exposes relevant metrics for dashboarding tools (Tableau, Looker, Power BI). |

---

## ⚙️ Key Engineering Decisions

* **Self-Managed Infrastructure over PaaS:** Deployed Airflow directly on a GCP VM rather than using Cloud Composer. This demonstrates a deeper understanding of infrastructure provisioning, service account permissions, and environment configuration.
* **Decoupled Transformation Logic:** Maintained transformation logic in isolated `.sql` files rather than embedding query strings directly into Airflow DAGs. This mirrors enterprise production standards, allowing data analysts to update SQL logic without touching orchestration code.
* **Cost & Performance Optimization:** By generating intermediate country-specific tables in the transformed layer, downstream reporting queries scan significantly less data, lowering BigQuery compute costs and improving BI dashboard load times.

---

## 🚀 How to Run Locally

**Prerequisites:**
* A GCP project with BigQuery and Cloud Storage APIs enabled.
* A GCP VM with Apache Airflow and the Google Provider package installed.
* A configured Service Account with GCS and BigQuery Admin access.

**1. Clone the repository and configure GCP variables**
Update the following variables in `my_pipeline.py`:
```python
project_id = "your-gcp-project-id"
bucket_id = "your-gcs-bucket"
dataset_id = "staging_dataset"
transform_dataset_id = "transformed_dataset"
reporting_dataset_id = "reporting_dataset"