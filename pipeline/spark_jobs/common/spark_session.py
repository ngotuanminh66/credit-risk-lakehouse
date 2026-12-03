# FILE: pipeline/spark_jobs/common/spark_session.py
from pyspark.sql import SparkSession

def build_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )