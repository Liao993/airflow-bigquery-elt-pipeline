# Public Health ELT Pipeline on Google Cloud

This pipeline takes a one-million-row global health file from cloud storage to ready-to-chart views for five countries. Analysts get country-level data on chronic disease without touching the raw file.

**Stack:** Airflow on a Compute Engine VM · Google Cloud Storage · BigQuery · SQL · Python

![Dashboard built on the reporting views](./analytic.png)

## The problem

Everyone who needs a small slice of a large raw file ends up scanning and cleaning all of it. Here the slicing and column clean-up happen once, in the pipeline, for the USA, China, Germany, Japan and India.

## How it works

![Airflow DAG](./airflow.png)

| Step | Airflow operator | What it does |
| --- | --- | --- |
| Wait | `GCSObjectExistenceSensor` | Checks for the CSV in Cloud Storage for up to five minutes |
| Load | `GCSToBigQueryOperator` | Loads the file into a BigQuery staging table |
| Split | `BigQueryInsertJobOperator` | Builds six tables in parallel, one per country and one for all five together |
| Publish | `BigQueryInsertJobOperator` | Gives each table a reporting view with clean column names, limited to chronic diseases |

The data ends up in three layers:

| Layer | BigQuery object | Purpose |
| --- | --- | --- |
| Staging | `staging_dataset.global_data` | The raw file as it arrived |
| Transformed | `transformed_dataset.<country>_table` | One table per country |
| Reporting | `reporting_dataset.<country>_chronic_view` | What a dashboard connects to |

## Decisions worth explaining

- **Run Airflow on my own VM.** Cloud Composer would have been quicker to set up. Hosting it myself meant handling the server, service account and permissions directly, without the cost of a managed service.
- **Keep SQL out of the Python code.** Queries live in the `sql/` folder as templates. One template serves all five countries, and an analyst can change it without editing the DAG.
- **Give each country its own table.** A query about Japan reads only Japan's rows, which keeps BigQuery scans small.
- **Make reruns safe.** Each run replaces the staging table, the country tables and the views, so a new file never mixes with old results.
- **Build in parallel.** The countries do not depend on each other, so one slow or failed branch does not hold up the rest.

## Run it

You need a Google Cloud project, a Cloud Storage bucket, and Airflow with the Google provider installed. The service account needs access to both BigQuery and Cloud Storage.

1. Create three BigQuery datasets: `staging_dataset`, `transformed_dataset` and `reporting_dataset`.
2. Upload `global_health_data.csv` to your bucket.
3. Set `project_id` and `bucket_id` at the top of `my_pipeline.py`.
4. Copy `my_pipeline.py` and the `sql/` folder into your Airflow `dags/` folder.
5. Trigger the `ELT_Global_Health_Data` DAG.

## About the data

The file is a [public practice dataset](https://github.com/vishal-bulbule/elt-with-gcp-airflow). Counts are almost identical across countries and diseases, so this project shows the engineering and makes no health claims. The dashboard picture was taken before Cancer and Parkinson's were added to the views.

---

Built by **Henry Liao**, data and analytics engineer. More projects on my [GitHub profile](https://github.com/Liao993), and I write about data and AI engineering on [Medium](https://medium.com/@lhungen).
