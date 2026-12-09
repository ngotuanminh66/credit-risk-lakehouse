# FILE: pipeline/airflow/dags/cdc_flush_15m_dag.py
from __future__ import annotations

from datetime import datetime, timedelta
import pendulum # type: ignore[import-not-found]
from airflow import DAG # type: ignore[import-not-found]
from airflow.operators.python import PythonOperator # type: ignore[import-not-found]
from spark_docker_exec import run_spark_submit # type: ignore[import-not-found]

LOCAL_TZ = pendulum.timezone('Asia/Ho_Chi_Minh')

def _flush_cdc_kafka_to_raw(**context) -> None:
    batch_id = f"cdc15m_{context['ts_nodash']}"
    run_spark_submit(
        script_path="/opt/spark_jobs/streaming/stream_cdc_kafka_to_hdfs.py",
        script_args=[
            "/opt/configs/tables.yml",
            batch_id,
            "available_now"
        ]
    )

default_args = {
    "owner": "DE",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=5),
}

with DAG(
    dag_id="cdc_flush_kafka_to_raw_15m",
    default_args=default_args,
    description="Xả sự kiện CDC từ Kafka xuống HDFS Raw mỗi 15 phút (availableNow=True)",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=LOCAL_TZ),
    catchup=False,
    tags=["cdc", "ingestion", "raw", "15m"],
    max_active_runs=1,
) as dag:
    flush_15m = PythonOperator(
        task_id="flush_cdc_topics_to_hdfs_raw",
        python_callable=_flush_cdc_kafka_to_raw,
        priority_weight=2,
        pool="spark_single_slot",
    )