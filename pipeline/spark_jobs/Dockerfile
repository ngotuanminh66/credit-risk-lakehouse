# FILE: pipeline/spark_jobs/Dockerfile
FROM apache/spark:3.5.1-python3

USER root

RUN pip install --no-cache-dir \
    "psycopg2-binary" \
    "pyyaml" \
    "pytest" \
    "chispa" && \
    pip install --no-cache-dir --no-deps "delta-spark==3.2.0"