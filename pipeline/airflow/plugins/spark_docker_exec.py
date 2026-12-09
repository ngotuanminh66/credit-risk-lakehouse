# FILE: pipeline/airflow/plugins/spark_docker_exec.py
from __future__ import annotations

import logging
import os
from typing import Sequence

import docker # type: ignore[import-not-found]
from airflow.exceptions import AirflowException # type: ignore[import-not-found]

logger = logging.getLogger(__name__)

SPARK_CONTAINER_NAME = os.getenv("SPARK_CONTAINER_NAME", "credit-spark-engine")
SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "spark://spark:7077")

def run_spark_submit(
    script_path: str,
    script_args: Sequence[str] = (),
    extra_spark_args: Sequence[str] = (),
    container_name: str = SPARK_CONTAINER_NAME
) -> None:
    """Thực thi spark-submit bên trong container Spark và stream log về Airflow UI."""

    cmd = [
        "/opt/spark/bin/spark-submit",
        "--master",
        SPARK_MASTER_URL,
        *extra_spark_args,
        script_path,
        *script_args,
    ]
    logger.info("Executing in container '%s': %s", container_name, " ".join(cmd))

    client = docker.from_env()
    try:
        container = client.containers.get(container_name)
        exec_instance = client.api.exec_create(
            container.id,
            cmd=cmd,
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
                    logger.info("[SPARK] %s", line)
        if buffer.strip():
            logger.info("[SPARK] %s", buffer)

        inspect = client.api.exec_inspect(exec_id)
        raw_exit_code = inspect.get("ExitCode")
        exit_code = 1 if raw_exit_code is None else int(raw_exit_code)
        if exit_code != 0:
            raise AirflowException(
                f"spark-submit failed with exit_code={exit_code} for {script_path}"
            )
    finally:
        client.close()
    