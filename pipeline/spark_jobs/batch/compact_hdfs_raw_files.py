# FILE: pipeline/spark_jobs/batch/compact_hdfs_raw_files.py
from __future__ import annotations

from datetime import datetime, timedelta
import math
import sys
import uuid

sys.path.insert(0, "/opt/spark_jobs")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.config_loader import load_tables_config
from common.spark_session import build_spark_session


def _get_hdfs_fs(spark: SparkSession, uri_str: str):
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(uri_str), conf)
    return fs, jvm.org.apache.hadoop.fs.Path


def _inspect_parquet_dir(fs, path_cls, dir_path_str: str) -> tuple[int, int, list[str]]:
    """Đếm số file .parquet, tổng dung lượng (bytes) và danh sách thư mục con trực tiếp."""
    root = path_cls(dir_path_str)
    if not fs.exists(root):
        return 0, 0, []

    subdirs: list[str] = []
    for st in fs.listStatus(root):
        if st.isDirectory():
            subdirs.append(st.getPath().getName())

    file_count = 0
    total_bytes = 0
    it = fs.listFiles(root, True)
    while it.hasNext():
        st = it.next()
        name = st.getPath().getName()
        if name.endswith(".parquet"):
            file_count += 1
            total_bytes += int(st.getLen())
    return file_count, total_bytes, subdirs


def compact_delta_partition(
    spark: SparkSession, base_path: str, table_name: str, target_date: str, target_file_mb: float
) -> None:
    """Gộp small files an toàn ACID cho bảng Delta Lake bằng OPTIMIZE."""
    from delta.tables import DeltaTable

    target_bytes = int(target_file_mb * 1024 * 1024)
    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(target_bytes))

    delta_tbl = DeltaTable.forPath(spark, base_path)
    metrics_df = (
        delta_tbl.optimize()
        .where(f"ingest_date = '{target_date}'")
        .executeCompaction()
    )
    rows = metrics_df.collect()
    if rows:
        m = rows[0]["metrics"]
        added = m["numFilesAdded"] if m else 0
        removed = m["numFilesRemoved"] if m else 0
        print(
            f"[COMPACT DELTA]   {table_name:<22} | date={target_date} | "
            f"removed={removed} files -> added={added} files (~{target_file_mb}MB)"
        )
    else:
        print(f"[COMPACT DELTA]   {table_name:<22} | date={target_date} | Không có file cần gộp")


def compact_parquet_partition(
    spark: SparkSession, base_path: str, table_name: str, target_date: str, target_file_mb: float
) -> None:
    """
    Gộp 24 thư mục ingest_hour=* của ngày target_date thành 1-2 file Parquet lớn (~2MB)
    dưới phân vùng ingest_hour=ALL và hoán đổi thư mục nguyên tử (có rollback).
    """
    fs, Path = _get_hdfs_fs(spark, base_path)
    part_path_str = f"{base_path}/ingest_date={target_date}"
    file_cnt, total_bytes, subdirs = _inspect_parquet_dir(fs, Path, part_path_str)

    if file_cnt == 0:
        print(f"[COMPACT SKIP]    {table_name:<22} | Không có dữ liệu ngày {target_date}")
        return

    target_bytes = int(target_file_mb * 1024 * 1024)
    num_output_files = max(1, min(4, math.ceil(total_bytes / target_bytes)))

    # Idempotent: bỏ qua nếu đã gộp về ingest_hour=ALL và số file đã đạt chuẩn
    if subdirs == ["ingest_hour=ALL"] and file_cnt <= num_output_files:
        print(
            f"[COMPACT OK]      {table_name:<22} | date={target_date} đã gọn "
            f"({file_cnt} file, {total_bytes / 1024:.1f} KB)"
        )
        return

    run_uid = uuid.uuid4().hex[:10]
    tmp_root_str = f"hdfs://namenode:9000/datalake/_tmp_compaction/{table_name}_{run_uid}"
    tmp_part_path = Path(f"{tmp_root_str}/ingest_date={target_date}")
    target_part_path = Path(part_path_str)
    backup_part_path = Path(f"{base_path}/_bak_ingest_date={target_date}_{run_uid}")
    tmp_root_path = Path(tmp_root_str)

    try:
        df_day = spark.read.option("basePath", base_path).parquet(part_path_str)
        if "ingest_hour" in df_day.columns:
            df_day = df_day.withColumn("ingest_hour", F.lit("ALL"))
            partition_cols = ["ingest_date", "ingest_hour"]
        else:
            partition_cols = ["ingest_date"]

        (
            df_day.coalesce(num_output_files)
            .write.mode("overwrite")
            .partitionBy(*partition_cols)
            .parquet(tmp_root_str)
        )

        # Hoán đổi thư mục nguyên tử trên NameNode
        if not fs.rename(target_part_path, backup_part_path):
            raise RuntimeError(f"Không thể backup phân vùng {part_path_str}")
        try:
            if not fs.rename(tmp_part_path, target_part_path):
                raise RuntimeError(f"Không thể commit phân vùng mới {part_path_str}")
        except Exception:
            # Rollback ngay về phân vùng cũ nếu bước commit lỗi
            if fs.exists(backup_part_path) and not fs.exists(target_part_path):
                fs.rename(backup_part_path, target_part_path)
            raise

        fs.delete(backup_part_path, True)
        new_cnt, new_bytes, _ = _inspect_parquet_dir(fs, Path, part_path_str)
        print(
            f"[COMPACT PARQUET] {table_name:<22} | date={target_date} | "
            f"{file_cnt} files ({total_bytes / 1024:.1f} KB) -> "
            f"{new_cnt} files ({new_bytes / 1024:.1f} KB)"
        )
    finally:
        if fs.exists(tmp_root_path):
            fs.delete(tmp_root_path, True)


def compact_table_raw(
    spark: SparkSession, table_name: str, table_meta: dict, target_date: str, target_file_mb: float
) -> None:
    mode = table_meta.get("mode", "")
    if mode == "cdc":
        base_path = f"hdfs://namenode:9000/datalake/raw/cdc/{table_name}"
    elif mode == "incremental":
        base_path = f"hdfs://namenode:9000/datalake/raw/inc/{table_name}"
    else:
        # Bảng full đã ghi coalesce(1) theo ingest_date
        return

    fs, Path = _get_hdfs_fs(spark, base_path)
    if not fs.exists(Path(base_path)):
        print(f"[COMPACT SKIP]    {table_name:<22} | Chưa tồn tại {base_path}")
        return

    if fs.exists(Path(f"{base_path}/_delta_log")):
        compact_delta_partition(spark, base_path, table_name, target_date, target_file_mb)
    else:
        compact_parquet_partition(spark, base_path, table_name, target_date, target_file_mb)


if __name__ == "__main__":
    config_path = sys.argv[1] if len(sys.argv) > 1 else "/opt/configs/tables.yml"
    target_date = (
        sys.argv[2]
        if len(sys.argv) > 2
        else (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
    )
    target_file_mb = float(sys.argv[3]) if len(sys.argv) > 3 else 2.0

    spark = build_spark_session("Credit_Lakehouse_HDFS_Raw_Compaction")
    try:
        cfg = load_tables_config(config_path)
        print(
            f"[HDFS COMPACTION] Bắt đầu gộp small files cho ingest_date={target_date} "
            f"(target ~{target_file_mb} MB/file)"
        )
        for tbl_name, tbl_meta in cfg.get("tables", {}).items():
            compact_table_raw(spark, tbl_name, tbl_meta, target_date, target_file_mb)
    finally:
        spark.stop()