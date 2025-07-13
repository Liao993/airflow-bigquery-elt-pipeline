# Public Health ELT Pipeline with GCP and Apache Airflow

## 📌 Project Overview

This project showcases an ELT (Extract, Load, Transform) pipeline that processes over 1 million rows of global health data using Google Cloud Platform services and Apache Airflow. The goal is to support public health research by building a reporting data mart focused on chronic diseases for top GDP countries.

## Pipeline Overview

![airflow.png](./airflow.png)

## 🚀 Tech Stack

- **Google Cloud Storage**: Stores source data files (.csv)
- **BigQuery**: Handles staging, transformation, and reporting
- **Apache Airflow**: Orchestrates the ELT workflow
- **GCP Compute Engine (VM)**: Hosts Apache Airflow

for building Apache Airflow VM instance on GCP - Please check https://blog.det.life/your-first-data-engineering-project-with-google-cloud-virtual-machines-heres-why-and-how-to-set-it-f8a361fa37e1?source=friends_link&sk=2cc842d93f7c86953b03fec500aaf424

## 📊 Key Steps

1. **Data Extraction**: Upload a health dataset to Cloud Storage.
2. **Data Loading**: Load the CSV into a BigQuery staging table.
3. **Data Transformation**:
   - Clean and structure the data.
   - Partition by top 5 GDP countries.
   - Filter to chronic diseases without treatment/vaccination.
4. **Reporting**:
   - Build a chronic disease data mart for country-level health insights.

## Data Source

https://github.com/vishal-bulbule/elt-with-gcp-airflow/blob/master/global_health_data.zip
