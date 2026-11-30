
from datetime import datetime, timedelta

from airflow import DAG

from airflow.providers.standard.operators.empty import EmptyOperator

from airflow.providers.google.cloud.operators.gcs import (
    GCSCreateBucketOperator,
)

from airflow.providers.google.cloud.transfers.gcs_to_gcs import (
    GCSToGCSOperator,
)

from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCreateEmptyDatasetOperator,
    BigQueryCreateTableOperator,
    BigQueryInsertJobOperator,
)

from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

PROJECT_ID = "vteja-b56"

GCP_CONN_ID = "google_cloud_default"

GCS_BUCKET = "gcp-operator-bucket-b56"

SOURCE_BUCKET = "teja-bucket-b56"

SOURCE_FILE = "ecommerce_sales_analytics_5000.csv"

GCS_LOCATION = "US"
BQ_LOCATION = "US"

GCP_STAGE = "gcp_stage"
GCP_HIST = "gcp_hist"
GCP_AUDIT = "gcp_audit"


STAGE_SCHEMA = [
    {"name": "order_id", "type": "STRING", "mode": "NULLABLE"},
    {"name": "order_date", "type": "STRING", "mode": "NULLABLE"},
    {"name": "customer_id", "type": "STRING", "mode": "NULLABLE"},
    {"name": "product_category", "type": "STRING", "mode": "NULLABLE"},
    {"name": "region", "type": "STRING", "mode": "NULLABLE"},
    {"name": "quantity", "type": "STRING", "mode": "NULLABLE"},
    {"name": "unit_price", "type": "STRING", "mode": "NULLABLE"},
    {"name": "discount", "type": "STRING", "mode": "NULLABLE"},
    {"name": "payment_method", "type": "STRING", "mode": "NULLABLE"},
    {"name": "delivery_days", "type": "STRING", "mode": "NULLABLE"},
    {"name": "customer_rating", "type": "STRING", "mode": "NULLABLE"},
    {"name": "revenue", "type": "STRING", "mode": "NULLABLE"},
]


# --------------------------------------------------
# DEFAULT ARGUMENTS
# --------------------------------------------------

default_args = {
    "owner": "TEJA",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
}


# --------------------------------------------------
# DAG DEFINITION
# --------------------------------------------------

with DAG(
    dag_id="GCP_Operators_DAG",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["GCP_OPERATORS", "GCS", "BIGQUERY","ETL"],
) as dag:

    # 1. START TASK

    empty_start = EmptyOperator(
        task_id="start"
    )

    # 2. CREATE GCS BUCKET

    create_bucket = GCSCreateBucketOperator(
        task_id="new_bucket",
        bucket_name=GCS_BUCKET,
        location=GCS_LOCATION,
        storage_class="STANDARD",
        gcp_conn_id=GCP_CONN_ID,
    )

    # 3. COPY FILE FROM SOURCE BUCKET

    copy_data = GCSToGCSOperator(
        task_id="copy_data",
        source_bucket=SOURCE_BUCKET,
        source_object=SOURCE_FILE,
        destination_bucket=GCS_BUCKET,
        destination_object=SOURCE_FILE,
        gcp_conn_id=GCP_CONN_ID,
    )

    # 4. CREATE BIGQUERY DATASETS

    stage_dataset = BigQueryCreateEmptyDatasetOperator(
        task_id="stage_dataset",
        project_id=PROJECT_ID,
        dataset_id=GCP_STAGE,
        location=BQ_LOCATION,
        gcp_conn_id=GCP_CONN_ID,
    )

    hist_dataset = BigQueryCreateEmptyDatasetOperator(
        task_id="hist_dataset",
        project_id=PROJECT_ID,
        dataset_id=GCP_HIST,
        location=BQ_LOCATION,
        gcp_conn_id=GCP_CONN_ID,
    )

    audit_dataset = BigQueryCreateEmptyDatasetOperator(
        task_id="audit_dataset",
        project_id=PROJECT_ID,
        dataset_id=GCP_AUDIT,
        location=BQ_LOCATION,
        gcp_conn_id=GCP_CONN_ID,
    )

    # 5. CREATE STAGING TABLE

    create_stage_table = BigQueryCreateTableOperator(
        task_id="create_stage_table",
        project_id=PROJECT_ID,
        dataset_id=GCP_STAGE,
        table_id="gcp_stage_table",
        gcp_conn_id=GCP_CONN_ID,
        table_resource={
            "schema": {
                "fields": [
                    {"name": "order_id", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "order_date", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "customer_id", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "product_category", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "region", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "quantity", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "unit_price", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "discount", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "payment_method", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "delivery_days", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "customer_rating", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "revenue", "type": "STRING", "mode": "NULLABLE"},
                ]
            }
        },
    )

    # 6. CREATE HISTORICAL TABLE

    create_hist_table = BigQueryCreateTableOperator(
        task_id="create_hist_table",
        project_id=PROJECT_ID,
        dataset_id=GCP_HIST,
        table_id="gcp_hist_table",
        gcp_conn_id=GCP_CONN_ID,
        table_resource={
            "schema": {
                "fields": [
                    {"name": "order_id", "type": "INTEGER", "mode": "NULLABLE"},
                    {"name": "order_date", "type": "DATE", "mode": "NULLABLE"},
                    {"name": "customer_id", "type": "INTEGER", "mode": "NULLABLE"},
                    {"name": "product_category", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "region", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "quantity", "type": "INTEGER", "mode": "NULLABLE"},
                    {"name": "unit_price", "type": "FLOAT", "mode": "NULLABLE"},
                    {"name": "discount", "type": "FLOAT", "mode": "NULLABLE"},
                    {"name": "payment_method", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "delivery_days", "type": "INTEGER", "mode": "NULLABLE"},
                    {"name": "customer_rating", "type": "FLOAT", "mode": "NULLABLE"},
                    {"name": "revenue", "type": "FLOAT", "mode": "NULLABLE"},
                ]
            }
        },
    )

    # 7. CREATE AUDIT TABLE

    create_audit_table = BigQueryCreateTableOperator(
        task_id="create_audit_table",
        project_id=PROJECT_ID,
        dataset_id=GCP_AUDIT,
        table_id="gcp_audit_table",
        gcp_conn_id=GCP_CONN_ID,
        table_resource={
            "schema": {
                "fields": [
                    {"name": "dataset_name", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "table_name", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "no_of_rows", "type": "INTEGER", "mode": "NULLABLE"},
                    {"name": "load_dt", "type": "DATETIME", "mode": "NULLABLE"},
                    {"name": "created_by", "type": "STRING", "mode": "NULLABLE"},
                ]
            }
        },
    )

    # 8. LOAD GCS DATA INTO BIGQUERY STAGING TABLE

    load_gcs_to_bq = GCSToBigQueryOperator(
        task_id="load_ecommerce_stage_data",
        bucket=GCS_BUCKET,
        source_objects=[SOURCE_FILE],
        destination_project_dataset_table=(
            f"{PROJECT_ID}.{GCP_STAGE}.gcp_stage_table"
        ),
        source_format="CSV",
        autodetect=False,
        skip_leading_rows=1,
        schema_fields=STAGE_SCHEMA,
        write_disposition="WRITE_TRUNCATE",
        create_disposition="CREATE_NEVER",
        gcp_conn_id=GCP_CONN_ID,
    )

    # 9. INSERT STAGING DATA INTO HISTORICAL TABLE

    insert_hist_data = BigQueryInsertJobOperator(
        task_id="insert_hist_data",
        project_id=PROJECT_ID,
        location=BQ_LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": f"""
                    INSERT INTO `{PROJECT_ID}.{GCP_HIST}.gcp_hist_table`
                    (
                        order_id,
                        order_date,
                        customer_id,
                        product_category,
                        region,
                        quantity,
                        unit_price,
                        discount,
                        payment_method,
                        delivery_days,
                        customer_rating,
                        revenue
                    )
                    SELECT
                        SAFE_CAST(order_id AS INT64),
                        SAFE.PARSE_DATE('%m/%d/%Y', order_date),
                        SAFE_CAST(customer_id AS INT64),
                        INITCAP(TRIM(product_category)),
                        INITCAP(TRIM(region)),
                        SAFE_CAST(quantity AS INT64),
                        SAFE_CAST(unit_price AS FLOAT64),
                        SAFE_CAST(discount AS FLOAT64),
                        TRIM(payment_method),
                        SAFE_CAST(delivery_days AS INT64),
                        SAFE_CAST(customer_rating AS FLOAT64),
                        SAFE_CAST(revenue AS FLOAT64)
                    FROM `{PROJECT_ID}.{GCP_STAGE}.gcp_stage_table`
                """,
                "useLegacySql": False,
            }
        },
    )

    # 10. INSERT STAGING AUDIT LOG

    insert_stg_audit_log = BigQueryInsertJobOperator(
        task_id="insert_stg_audit_log",
        project_id=PROJECT_ID,
        location=BQ_LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": f"""
                    INSERT INTO `{PROJECT_ID}.{GCP_AUDIT}.gcp_audit_table`
                    (
                        dataset_name,
                        table_name,
                        no_of_rows,
                        load_dt,
                        created_by
                    )
                    SELECT
                        '{GCP_STAGE}',
                        'gcp_stage_table',
                        COUNT(*),
                        CURRENT_DATETIME(),
                        'TEJA'
                    FROM `{PROJECT_ID}.{GCP_STAGE}.gcp_stage_table`
                """,
                "useLegacySql": False,
            }
        },
    )

    # 11. INSERT HISTORICAL AUDIT LOG

    insert_hist_audit_log = BigQueryInsertJobOperator(
        task_id="insert_hist_audit_log",
        project_id=PROJECT_ID,
        location=BQ_LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": f"""
                    INSERT INTO `{PROJECT_ID}.{GCP_AUDIT}.gcp_audit_table`
                    (
                        dataset_name,
                        table_name,
                        no_of_rows,
                        load_dt,
                        created_by
                    )
                    SELECT
                        '{GCP_HIST}',
                        'gcp_hist_table',
                        COUNT(*),
                        CURRENT_DATETIME(),
                        'TEJA'
                    FROM `{PROJECT_ID}.{GCP_HIST}.gcp_hist_table`
                """,
                "useLegacySql": False,
            }
        },
    )

    # 12. STOP TASK

    empty_stop = EmptyOperator(
        task_id="stop"
    )

    # --------------------------------------------------
    # TASK DEPENDENCIES
    # --------------------------------------------------

    empty_start >> create_bucket >> copy_data

    copy_data >> [
        stage_dataset,
        hist_dataset,
        audit_dataset,
    ]

    stage_dataset >> create_stage_table
    hist_dataset >> create_hist_table
    audit_dataset >> create_audit_table

    create_stage_table >> load_gcs_to_bq

    load_gcs_to_bq >> [
        insert_hist_data,
        insert_stg_audit_log,
    ]

    create_hist_table >> insert_hist_data

    create_audit_table >> [
        insert_stg_audit_log,
        insert_hist_audit_log,
    ]

    insert_hist_data >> insert_hist_audit_log

    [
        insert_stg_audit_log,
        insert_hist_audit_log,
    ] >> empty_stop
