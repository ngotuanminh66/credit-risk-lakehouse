"""
Spark Session Builder chuẩn tỷ lệ 1:1000 (Tối ưu cho máy 16GB RAM / i3-10105F)
Đặt tại: pipeline/spark_jobs/common/spark_session.py
"""
import os
from pyspark.sql import SparkSession


def get_spark_session(app_name: str, master: str = None) -> SparkSession:
    """
    Khởi tạo SparkSession với cấu hình gọn nhẹ:
    - spark.sql.shuffle.partitions = 2
    - spark.default.parallelism = 2
    - Memory: 512m Driver / 512m Executor
    """
    spark_master = master or os.getenv("SPARK_MASTER", "local[2]")
    hdfs_url = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000")

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(spark_master)
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "512m"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "512m"))
        .config("spark.executor.cores", os.getenv("SPARK_EXECUTOR_CORES", "2"))
        .config("spark.cores.max", "2")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "2"))
        .config("spark.default.parallelism", os.getenv("SPARK_DEFAULT_PARALLELISM", "2"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.hadoop.fs.defaultFS", hdfs_url)
        .config("spark.hadoop.dfs.blocksize", "1048576")  # 1MB block
        .config("spark.hadoop.dfs.replication", "1")
    )

    return builder.getOrCreate()
