# FILE: pipeline/airflow/dags/nightly_maintenance_and_reconcile_dag.py
from __future__ import annotations

from datetime import datetime, timedelta
import logging
import os

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule
import pendulum
import psycopg2

from spark_docker_exec import run_python_in_spark, run_spark_submit

logger = logging.getLogger(__name__)
LOCAL_TZ = pendulum.timezone("Asia/Ho_Chi_Minh")


def _target_d_minus_1(context) -> str:
    """Lấy ngày D-1 theo múi giờ Asia/Ho_Chi_Minh."""
    end_local = context["data_interval_end"].in_timezone(LOCAL_TZ)
    return end_local.subtract(days=1).strftime("%Y-%m-%d")


def _run_reconcile_nightly_hash(**context) -> None:
    target_date = _target_d_minus_1(context)
    run_spark_submit(
        script_path="/opt/spark_jobs/batch/reconcile_nightly_hash.py",
        script_args=["/opt/configs/tables.yml", target_date, "7"],
    )


def _branch_check_resync_queue(**context) -> str:
    """Kiểm tra etl_control.resync_queue để rẽ nhánh Self-Healing hoặc bỏ qua."""
    conn = psycopg2.connect(
        host=os.getenv("DBT_POSTGRES_HOST", "postgres-dw"),
        port=int(os.getenv("DBT_POSTGRES_PORT", "5432")),
        dbname=os.getenv("DBT_POSTGRES_DBNAME", "credit_dw"),
        user=os.getenv("DBT_POSTGRES_USER", "dw_admin"),
        password=os.getenv("DBT_POSTGRES_PASSWORD", "dw_password"),
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM etl_control.resync_queue WHERE status = 'PENDING';"
            )
            pending_cnt = int(cur.fetchone()[0])
    finally:
        conn.close()

    logger.info("etl_control.resync_queue PENDING count = %d", pending_cnt)
    if pending_cnt > 0:
        return "resync_mismatched_records"
    return "skip_resync"


def _run_resync_mismatched_records(**context) -> None:
    batch_id = f"resync_{context['ts_nodash']}"
    run_python_in_spark(
        script_path="/opt/spark_jobs/batch/resync_mismatched_records.py",
        script_args=["/opt/configs/tables.yml", batch_id],
    )


def _run_compact_hdfs_raw_files(**context) -> None:
    target_date = _target_d_minus_1(context)
    run_spark_submit(
        script_path="/opt/spark_jobs/batch/compact_hdfs_raw_files.py",
        script_args=["/opt/configs/tables.yml", target_date, "2.0"],
    )


default_args = {
    "owner": "DE",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=45),
}

with DAG(
    dag_id="nightly_maintenance_and_reconcile_dag",
    default_args=default_args,
    description=(
        "Bảo trì hằng đêm (02:00): Đối soát hash 7 ngày -> Self-Healing nếu có lệch "
        "-> Compaction HDFS Raw D-1"
    ),
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    tags=["nightly", "reconcile", "self-healing", "compaction"],
) as dag:
    reconcile_nightly_hash = PythonOperator(
        task_id="reconcile_nightly_hash",
        python_callable=_run_reconcile_nightly_hash,
        pool="spark_single_slot",
    )

    branch_check_resync = BranchPythonOperator(
        task_id="branch_check_resync_queue",
        python_callable=_branch_check_resync_queue,
    )

    resync_mismatched = PythonOperator(
        task_id="resync_mismatched_records",
        python_callable=_run_resync_mismatched_records,
    )

    dbt_refresh_after_resync = BashOperator(
        task_id="dbt_refresh_after_resync",
        bash_command=(
            "set -euo pipefail && "
            "cd /opt/airflow/dbt_credit_dw && "
            "dbt snapshot --profiles-dir . && "
            "dbt run --profiles-dir . && "
            "dbt test --profiles-dir ."
        ),
    )

    skip_resync = EmptyOperator(task_id="skip_resync")

    compact_hdfs_raw = PythonOperator(
        task_id="compact_hdfs_raw_files",
        python_callable=_run_compact_hdfs_raw_files,
        pool="spark_single_slot",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    reconcile_nightly_hash >> branch_check_resync
    branch_check_resync >> resync_mismatched >> dbt_refresh_after_resync >> compact_hdfs_raw
    branch_check_resync >> skip_resync >> compact_hdfs_raw