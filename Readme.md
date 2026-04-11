# Scalable Public Health ELT Pipeline — GCP, BigQuery & Airflow

> End-to-end ELT pipeline processing **1M+ global health records** on GCP, with
> country-level BigQuery partitioning and a chronic disease analytics data mart
> scoped to the top 5 GDP nations.

## Problem Statement

Global public health datasets are large, multi-country, and politically sensitive —
health ministries need access to *their* data, not everyone else's. This project
builds a scalable ELT pipeline that ingests raw records, partitions by country at
the storage layer, and delivers isolated chronic disease views ready for
ministerial-level dashboards.

## Architecture

### Airflow DAG

![Airflow DAG](airflow.png)

The pipeline runs fully automated. Task sequence:

```
check_file_exists (Sensor)
    → load_csv_to_bq
        → create_table_usa / china / germany / india / japan  [parallel]
        → create_top5_table
            → create_view_chronic_usa / china / germany / india / japan  [parallel]
                → all_individual_views_created (EmptyOperator)
```

### Data Layers

| Layer | Dataset | Description |
|---|---|---|
| Staging | `staging_dataset.global_data` | Raw CSV loaded from GCS, untouched |
| Transformed | `transformed_data.*` | Country-filtered tables, typed and cleaned |
| Reporting | `reporting_dataset.*` | Chronic disease views, one per country + top5 aggregate |

### Stack

| Component | Tool |
|---|---|
| Orchestration | Apache Airflow on GCP VM |
| Source Storage | Google Cloud Storage |
| Warehouse | BigQuery |
| Transformation | BigQuery SQL (DDL + DML) |
| Partitioning | By country (top 5 GDP nations) |
| Language | Python |

## Key Engineering Decisions

**Self-managed Airflow on GCP VM vs. Cloud Composer**
Cloud Composer is a managed Airflow service that abstracts infrastructure.
This project deliberately uses a raw GCP VM to demonstrate hands-on Airflow
setup — connection configuration, DAG deployment, scheduler management —
the kind of ownership expected in smaller DE teams without managed tooling budgets.

**BigQuery partitioning at the storage layer vs. runtime filtering**
Filtering with `WHERE country = 'USA'` on a 1M+ row unpartitioned table scans
the full dataset every time. Partitioning by country at table creation means
BigQuery only reads the relevant partition — predictable costs as data scales.

**Three-layer architecture (staging → transformed → reporting)**
Staging preserves raw data for auditability and reprocessing. Transformation
applies business logic without touching the source. Reporting delivers
consumption-ready, scoped views — clean separation of concerns, standard
in production warehouses (analogous to Bronze/Silver/Gold in Medallion architecture).

## Findings

![Analytics dashboard](analytic.png)

- Chronic disease burden (Leprosy, Diabetes, HIV/AIDS, Hepatitis, Alzheimer's,
  Asthma) is distributed evenly across all top 5 GDP countries — no outlier nation.
- Age group distribution (0-18, 19-35, 36-60, 61+) is uniform across countries,
  suggesting a balanced global cohort and no sampling bias in the source data.
- Year-over-year disease prevalence (2000–2009) is stable, confirming the pipeline
  correctly preserves time-series history without aggregation loss.
- Country-scoped chronic disease views are immediately BI-tool ready — plugging
  directly into Looker Studio or Tableau requires no additional transformation.

## Setup

### Prerequisites

- GCP project with BigQuery and Cloud Storage APIs enabled
- GCP VM instance with Apache Airflow installed
  → [Step-by-step setup guide (Medium)](https://blog.det.life/your-first-data-engineering-project-with-google-cloud-virtual-machines-heres-why-and-how-to-set-it-f8a361fa37e1?source=friends_link&sk=2cc842d93f7c86953b03fec500aaf424)
- Service account with roles: `BigQuery Data Editor`, `Storage Object Viewer`

### Dataset

[global_health_data.csv](https://github.com/vishal-bulbule/elt-with-gcp-airflow/blob/master/global_health_data.zip) — 1M+ records, global chronic disease data

### Environment Variables

```bash
GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json
GCS_BUCKET=your-bucket-name
BQ_PROJECT=your-gcp-project-id
BQ_STAGING_DATASET=staging_dataset
BQ_TRANSFORMED_DATASET=transformed_data
BQ_REPORTING_DATASET=reporting_dataset
```

### Run

```bash
# Place DAG file in Airflow DAGs folder
cp dags/public_health_elt.py ~/airflow/dags/

# Start Airflow
airflow webserver --port 8080 &
airflow scheduler &

# Trigger manually
airflow dags trigger public_health_elt
```