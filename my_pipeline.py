from datetime import datetime
from airflow import DAG # type: ignore
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor # type: ignore
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator # type: ignore
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator # type: ignore
from airflow.operators.empty import EmptyOperator # type: ignore

# DAG default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

# Define project, dataset, and table details
project_id = 'health-1millions-elt'
bucket_id = 'src-global-health-data'
dataset_id = 'staging_dataset'
transform_dataset_id = 'transformed_dataset'
reporting_dataset_id = 'reporting_dataset'
source_table = f'{project_id}.{dataset_id}.global_data'  # Main table loaded from CSV
countries = ['USA', 'China', 'Germany', 'Japan', 'India']
# DAG definition
with DAG(
    dag_id='ELT_Global_Health_Data',
    default_args=default_args,
    description='Load a CSV file from GCS to BigQuery and create country-specific tables and views',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['bigquery', 'gcs', 'csv'],
) as dag:

    # Task 1: Check if the file exists in GCS
    check_file_exists = GCSObjectExistenceSensor(
        task_id='check_file_exists',
        bucket=bucket_id,  # Replace with your bucket name
        object='global_health_data.csv',  # Replace with the file path in the bucket
        timeout=300,  # Maximum wait time in seconds
        poke_interval=30,  # Time interval in seconds to check again
        mode='poke',
    )

    # Task 2: Load CSV from GCS to BigQuery
    load_csv_to_bigquery = GCSToBigQueryOperator(
        task_id='load_csv_to_bq',
        bucket=bucket_id,  # Replace with your bucket name
        source_objects=['global_health_data.csv'],  # Path to your file in the bucket
        destination_project_dataset_table=source_table,
        source_format='CSV',
        allow_jagged_rows=True,
        ignore_unknown_values=True,
        write_disposition='WRITE_TRUNCATE',  # Options: WRITE_TRUNCATE, WRITE_APPEND, WRITE_EMPTY
        skip_leading_rows=1,  # Skip header row
        field_delimiter=',',
        autodetect=True,
    )

    # Empty task to act as a join point after all views are created
    all_individual_views_created = EmptyOperator(
        task_id='all_individual_views_created'
    )

    # Define initial task dependency
    check_file_exists >> load_csv_to_bigquery

    # Tasks 3: Create country-specific tables and views
    for country in countries:
        # Task to create country-specific tables
        create_table_task = BigQueryInsertJobOperator(
            task_id=f'create_table_{country.lower()}',
            configuration={
                "query": { "query": "{% include 'sql/create_country_table.sql' %}", "useLegacySql": False }
            },
            params={
                "project_id": project_id,
                "transform_dataset_id": transform_dataset_id,
                "source_table": source_table,
                "country": country,
                "country_lower": country.lower(),
            }
        )

        # Task to create view for each country-specific table with selected columns and filter
        create_view_task = BigQueryInsertJobOperator(
            task_id=f'create_view_chronic_{country.lower()}',
            configuration={
                "query": { "query": "{% include 'sql/create_country_view.sql' %}", "useLegacySql": False }
            },
            params={
                "project_id": project_id,
                "reporting_dataset_id": reporting_dataset_id,
                "transform_dataset_id": transform_dataset_id,
                "country_lower": country.lower(),
            }
        )

        # Define the dependency chain for this country's branch.
        # All branches start after load_csv_to_bigquery and converge on the final task.
        load_csv_to_bigquery >> create_table_task >> create_view_task >> all_individual_views_created

    #Task to create a top 5 countries table and view
    create_top5_table_task = BigQueryInsertJobOperator(
    task_id='create_top5_table',
    configuration={
        "query": { "query": "{% include 'sql/create_top5_table.sql' %}", "useLegacySql": False }
    },
    params={
        "project_id": project_id,
        "transform_dataset_id": transform_dataset_id,
        "source_table": source_table,
        "countries": tuple(countries),
    }
)

    create_top5_view_task = BigQueryInsertJobOperator(
        task_id='create_top5_chronic_view',
        configuration={
            "query": { "query": "{% include 'sql/create_top5_view.sql' %}", "useLegacySql": False }
        },
        params={
            "project_id": project_id,
            "reporting_dataset_id": reporting_dataset_id,
            "transform_dataset_id": transform_dataset_id,
        }
    )

    # Define task dependencies
    load_csv_to_bigquery >> create_top5_table_task >> create_top5_view_task >> all_individual_views_created