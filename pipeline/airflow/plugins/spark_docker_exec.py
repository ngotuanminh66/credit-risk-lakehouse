# FILE: pipeline/airflow/plugins/spark_docker_exec.py
from __future__ import annotations

import logging
import os
from typing import Sequence

from airflow.exceptions import AirflowException
import docker

logger = logging.getLogger(__name__)

SPARK_CONTAINER_NAME = os.getenv("SPARK_CONTAINER_NAME", "credit-spark-engine")
SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "spark://spark:7077")


def run_container_command(
    cmd: Sequence[str],
    container_name: str = SPARK_CONTAINER_NAME,
    log_prefix: str = "SPARK",
) -> None:
    """Thực thi lệnh bên trong container đích, stream log về Airflow UI và kiểm tra exit code."""
    cmd_list = list(cmd)
    logger.info("Executing in container '%s': %s", container_name, " ".join(cmd_list))

    client = docker.from_env()
    try:
        container = client.containers.get(container_name)
        exec_instance = client.api.exec_create(
            container.id,
            cmd=cmd_list,
            stdout=True,
            stderr=True,
        )
        exec_id = exec_instance["Id"]

        buffer = ""
        for chunk in client.api.exec_start(exec_id, stream=True):
            text = chunk.decode("utf-8", errors="replace")
            buffer += text
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                if line.strip():
                    logger.info("[%s] %s", log_prefix, line)
        if buffer.strip():
            logger.info("[%s] %s", log_prefix, buffer)

        inspect = client.api.exec_inspect(exec_id)
        exit_code = int(inspect.get("ExitCode", 1))
        if exit_code != 0:
            raise AirflowException(
                f"Command failed (exit_code={exit_code}) in '{container_name}': "
                f"{' '.join(cmd_list)}"
            )
    finally:
        client.close()


def run_spark_submit(
    script_path: str,
    script_args: Sequence[str] = (),
    extra_spark_args: Sequence[str] = (),
    container_name: str = SPARK_CONTAINER_NAME,
) -> None:
    """Thực thi spark-submit trong container Spark."""
    cmd = [
        "/opt/spark/bin/spark-submit",
        "--master",
        SPARK_MASTER_URL,
        *extra_spark_args,
        script_path,
        *script_args,
    ]
    run_container_command(cmd=cmd, container_name=container_name, log_prefix="SPARK")


def run_python_in_spark(
    script_path: str,
    script_args: Sequence[str] = (),
    container_name: str = SPARK_CONTAINER_NAME,
) -> None:
    """Chạy script Python thuần (không khởi tạo JVM) bên trong container Spark."""
    cmd = ["python3", script_path, *script_args]
    run_container_command(cmd=cmd, container_name=container_name, log_prefix="PY")