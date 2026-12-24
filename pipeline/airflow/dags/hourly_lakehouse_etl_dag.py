# FILE: pipeline/airflow/dags/hourly_lakehouse_etl_dag.py

from __future__ import annotations

from datetime import datetime, timedelta

import pendulum # type: ignore[import-not-found]

from airflow.models.dag import DAG # type: ignore[import-not-found]
from airflow.operators.python import PythonOperator # type: ignore[import-not-found]
from airflow.operators.bash import BashOperator # type: ignore[import-not-found]
from spark_docker_exec import run_spark_submit # type: ignore[import-not-found]

LOCAL_TZ = pendulum.timezone("Asia/Ho_Chi_Minh")

def _extract_jdbc_to_raw(**context) -> None:
    interval_start = context["data_interval_start"].in_timezone(LOCAL_TZ)
    interval_end = context["data_interval_end"].in_timezone(LOCAL_TZ)

    # Khi bấm Trigger thủ công, Airflow đặt start == end -> lùi 1 giờ để cửa sổ hợp lệ
    if interval_start >= interval_end:
        interval_start = interval_end.subtract(hours=1)
    
    start_iso = interval_start.strftime("%Y-%m-%d %H:%M:%S")
    end_iso = interval_end.strftime("%Y-%m-%d %H:%M:%S")
    batch_id = f"inc_{context['ts_nodash']}"

    run_spark_submit(
        script_path="/opt/spark_jobs/batch/extract_jdbc_to_hdfs_raw.py",
        script_args=["/opt/configs/tables.yml", start_iso, end_iso, batch_id],
    )
    
def _transform_raw_to_processed(**context) -> None:
    process_date = context["data_interval_end"].in_timezone(LOCAL_TZ)
    process_date_iso = process_date.strftime("%Y-%m-%d")

    batch_id = f"proc_{context['ts_nodash']}"

    run_spark_submit(
        script_path="/opt/spark_jobs/batch/transform_raw_to_processed.py",
        script_args=["/opt/configs/tables.yml", process_date_iso, batch_id],
    )

def _reconcile_and_load_staging(**context) -> None:
    process_date = (
        context["data_interval_end"].in_timezone(LOCAL_TZ).strftime("%Y-%m-%d")
    )
    batch_id = f"stg_{context['ts_nodash']}"

    run_spark_submit(
        script_path="/opt/spark_jobs/batch/reconcile_and_load_staging.py",
        script_args=["/opt/configs/tables.yml", process_date, batch_id],
    )

default_args = {
    "owner": "DE",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30)
}

with DAG(
    dag_id="hourly_credit_lakehouse_pipeline",
    start_date=datetime(2026, 1, 1, tzinfo=LOCAL_TZ),
    schedule="@hourly",
    description="ETL hằng giờ: JDBC Inc/Full -> Raw -> Processed (Dynamic PII Masking & Vault)",
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["raw", "hourly", "processed", "etl"]
) as dag:
    extract_jdbc_raw = PythonOperator(
        task_id="extract_jdbc_to_hdfs_raw",
        python_callable=_extract_jdbc_to_raw,
        pool="spark_single_slot",
    )

    transform_processed = PythonOperator(
        task_id="transform_raw_to_processed",
        python_callable=_transform_raw_to_processed,
        pool="spark_single_slot",
    )

    reconcile_load_staging = PythonOperator(
        task_id="reconcile_and_load_staging",
        python_callable=_reconcile_and_load_staging,
        pool="spark_single_slot",
    )

    run_dbt_snapshot = BashOperator(
        task_id="dbt_snapshot_scd2",
        bash_command=(
            "set -euo pipefail && "
            "cd /opt/airflow/dbt_credit_dw && "
            "dbt snapshot --profiles-dir ."
        ),
    )

    run_dbt_models = BashOperator(
        task_id="dbt_run_marts",
        bash_command=(
            "set -euo pipefail && "
            "cd /opt/airflow/dbt_credit_dw && "
            "dbt run --profiles-dir ."
        ),
    )

    run_dbt_tests = BashOperator(
        task_id="dbt_test_quality",
        bash_command=(
            "set -euo pipefail && "
            "cd /opt/airflow/dbt_credit_dw && "
            "dbt test --profiles-dir ."
        ),
    )

    (
        extract_jdbc_raw 
        >> transform_processed
        >> reconcile_load_staging
        >> run_dbt_snapshot 
        >> run_dbt_models 
        >> run_dbt_tests
    )