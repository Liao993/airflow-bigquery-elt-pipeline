# Public Health ELT Pipeline on GCP

An end-to-end ELT project that loads **1M+ global public health records** from
Google Cloud Storage into BigQuery, transforms the data into country-specific
tables, and publishes analytics-ready chronic disease views for reporting.

This project is designed to show practical **data engineering** and
**analytics engineering** skills: orchestration, cloud storage, warehouse
modeling, SQL transformation, reporting-layer design, and documentation of
business-ready outputs.

## What I Built

- Built an Apache Airflow DAG on a GCP VM to orchestrate the full ELT workflow.
- Loaded raw CSV data from Google Cloud Storage into a BigQuery staging table.
- Created transformed BigQuery tables for the top 5 GDP countries:
  `USA`, `China`, `Germany`, `Japan`, and `India`.
- Created reporting views that standardize column names and expose chronic
  disease metrics for BI tools.
- Added a combined `top5GDP_chronic_view` for cross-country comparison.
- Produced an analytics dashboard to validate trends across country, year,
  disease, gender, and age group.

## Architecture

![Airflow DAG](airflow.png)

```text
Google Cloud Storage
        |
        v
Airflow GCS file sensor
        |
        v
BigQuery staging table
        |
        v
Country-level transformed tables
        |
        v
Reporting views for chronic disease analysis
        |
        v
BI / dashboard layer
```

## Airflow Workflow

The DAG runs as a manually triggered pipeline and handles dependency order from
file arrival through reporting-view creation.

```text
check_file_exists
    -> load_csv_to_bq
        -> create_table_usa
        -> create_table_china
        -> create_table_germany
        -> create_table_japan
        -> create_table_india
        -> create_top5_table
            -> create country chronic disease views
            -> create top 5 GDP chronic disease view
            -> all_individual_views_created
```

## Data Model

| Layer | BigQuery asset | Purpose |
| --- | --- | --- |
| Staging | `staging_dataset.global_data` | Raw CSV data loaded from GCS with minimal changes |
| Transformed | `transformed_dataset.<country>_table` | Country-specific tables used to reduce repeated filtering and organize domain logic |
| Transformed | `transformed_dataset.top5GDP_table` | Combined table for top 5 GDP countries |
| Reporting | `reporting_dataset.<country>_chronic_view` | BI-ready chronic disease view for each country |
| Reporting | `reporting_dataset.top5GDP_chronic_view` | BI-ready aggregate view for top 5 GDP country comparison |

## Analytics Outputs

![Analytics dashboard](analytic.png)

The reporting layer supports analysis of:

- Chronic disease prevalence, incidence, mortality, and recovery rates.
- Disease trends across years.
- Country-level comparisons across the top 5 GDP countries.
- Age group and gender distribution.
- BI-ready views for dashboard tools such as Looker Studio, Tableau, or Power BI.

## Technical Skills Demonstrated

**Data engineering**

- Airflow DAG design and task dependency management.
- GCS-to-BigQuery ingestion using `GCSToBigQueryOperator`.
- File availability checks using `GCSObjectExistenceSensor`.
- BigQuery SQL execution through `BigQueryInsertJobOperator`.
- Cloud-based ELT workflow design on a self-managed GCP VM.

**Analytics engineering**

- Layered warehouse modeling: staging, transformed, and reporting.
- SQL-based transformation with reusable templated query files.
- Reporting-view design with standardized, BI-friendly column names.
- Domain-focused data marts for chronic disease analysis.
- Separation of raw, transformed, and consumption-ready data assets.

## Key Design Decisions

### Self-managed Airflow on a GCP VM

I used Apache Airflow on a VM instead of a fully managed service to demonstrate
hands-on orchestration ownership: DAG deployment, scheduling, Google provider
operators, service account access, and task monitoring.

### Layered ELT Instead of One-Step Loading

The pipeline keeps raw data in staging, applies country-level transformations in
a separate dataset, and exposes final views in a reporting dataset. This makes
the project easier to audit, rerun, debug, and extend.

### Country Tables Plus Reporting Views

The transformed layer creates country-specific tables so downstream reporting
queries do not repeatedly scan and filter the full raw table. The reporting
views then select only the columns needed for analytics and standardize names
for dashboard use.

### SQL Files Separate From DAG Code

Transformation SQL lives in the `sql/` folder and is included by Airflow at
runtime. This keeps orchestration logic in Python and transformation logic in
SQL, which is closer to how production analytics teams maintain pipelines.

## Repository Structure

```text
.
├── my_pipeline.py
├── sql/
│   ├── create_country_table.sql
│   ├── create_country_view.sql
│   ├── create_top5_table.sql
│   └── create_top5_view.sql
├── airflow.png
├── analytic.png
└── Readme.md
```

## Source Dataset

Dataset used for the project:

[global_health_data.csv](https://github.com/vishal-bulbule/elt-with-gcp-airflow/blob/master/global_health_data.zip)

The dataset contains 1M+ global health records with fields for country, disease,
year, demographic groups, and public health metrics.

## How to Run

### Prerequisites

- GCP project with BigQuery and Cloud Storage APIs enabled.
- GCP VM with Apache Airflow installed.
- Service account with access to Cloud Storage and BigQuery.
- Airflow Google provider package installed.

### Configure Project Values

Update these values in `my_pipeline.py` for your GCP environment:

```python
project_id = "your-gcp-project-id"
bucket_id = "your-gcs-bucket"
dataset_id = "staging_dataset"
transform_dataset_id = "transformed_dataset"
reporting_dataset_id = "reporting_dataset"
```

### Deploy the DAG

```bash
cp my_pipeline.py ~/airflow/dags/
cp -r sql ~/airflow/dags/
airflow dags trigger ELT_Global_Health_Data
```

## Interview Talking Points

- Designed a cloud ELT workflow from file arrival to reporting-ready views.
- Used Airflow operators to coordinate GCS ingestion and BigQuery SQL jobs.
- Modeled the warehouse into clear staging, transformed, and reporting layers.
- Built reusable SQL templates instead of embedding transformation queries in
  Python.
- Created data marts that support both country-specific and cross-country public
  health analysis.
