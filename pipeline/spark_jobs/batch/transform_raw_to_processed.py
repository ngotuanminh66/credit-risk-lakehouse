# FILE: pipeline/spark_jobs/batch/transform_raw_to_processed.py
from __future__ import annotations
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType
from datetime import datetime
import os
import sys

sys.path.insert(0, "/opt/spark_jobs")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from common.spark_session import build_spark_session
from common.config_loader import load_tables_config, get_oltp_jdbc_config, get_dw_jdbc_config
from common.etl_logger import log_batch_status
from common.cdc_schemas import CDC_SCHEMAS, CDC_DATE_COLUMNS, CDC_TIMESTAMP_COLUMNS

DEFAULT_SALT = os.getenv("PII_HASH_SALT", "BankCreditRiskLakehouseSalt2026")
# Chỉ cho phép ghi đè nếu event mới có (lsn, ts_ms, kafka_offset) lớn hơn bản đang lưu.
# Dùng struct(...) để so sánh theo đúng thứ tự ưu tiên.
CDC_NEWER_CONDITION = (
    "struct("
    "coalesce(s.change_seq_lsn, -1), "
    "coalesce(s.source_ts_ms, -1), "
    "coalesce(s.kafka_offset, -1)"
    ") > struct("
    "coalesce(t.change_seq_lsn, -1), "
    "coalesce(t.source_ts_ms, -1), "
    "coalesce(t.kafka_offset, -1)"
    ")"
)

def fetch_pii_catalog_map(spark: SparkSession, oltp_cfg: dict) -> dict:
    """Đọc danh sách cột PII:high từ view public.v_pii_catalog trên core_banking."""
    query = "(SELECT table_name, column_name FROM public.v_pii_catalog WHERE pii_tag = 'PII:high') AS pii_src"
    pii_map: dict[str, list[str]] = {}
    try:
        df_cat = spark.read.jdbc(
            url=oltp_cfg["url"],
            table=query,
            properties=oltp_cfg["properties"],
        )
        for row in df_cat.collect():
            tbl = row["table_name"]
            col = row["column_name"]
            pii_map.setdefault(tbl, [])
            if col not in pii_map[tbl]:
                pii_map[tbl].append(col)
    except Exception as exc:
        raise RuntimeError(f"Không đọc được v_pii_catalog, dừng để tránh lộ PII: {exc}") from exc
    return pii_map


def sha256_salted_col(col_expr, salt: str):
    """Băm SHA-256 kèm salt; giữ NULL nếu giá trị đầu vào là NULL."""
    return F.when(
        col_expr.isNotNull(),
        F.sha2(F.concat_ws("", col_expr.cast("string"), F.lit(salt)), 256),
    ).otherwise(F.lit(None).cast("string"))

def _debezium_epoch_days_to_date(col_expr):
    """Chuyển số ngày từ 1970-01-01 (Debezium connect Date) sang DateType."""
    return F.when(
        col_expr.isNotNull(),
        F.date_add(F.lit("1970-01-01").cast("date"), col_expr.cast("int")),
    ).otherwise(F.lit(None).cast("date"))


def _debezium_epoch_to_timestamp(col_expr):
    """Chuyển epoch microseconds / milliseconds / seconds từ Debezium sang TimestampType."""
    return (
        F.when(col_expr.isNull(), F.lit(None).cast("timestamp"))
        .when(
            F.abs(col_expr) >= F.lit(100_000_000_000_000),
            (col_expr / F.lit(1_000_000.0)).cast("timestamp"),
        )
        .when(
            F.abs(col_expr) >= F.lit(100_000_000_000),
            (col_expr / F.lit(1_000.0)).cast("timestamp"),
        )
        .otherwise(col_expr.cast("double").cast("timestamp"))
    )

def _dedup_latest(df, primary_key_col: str, order_cols: list[str]):
    """Khử trùng xác định theo khóa chính, ưu tiên bản ghi mới nhất."""
    available_order = []
    for c in order_cols:
        if c in df.columns and c not in available_order:
            available_order.append(c)

    if len(available_order) == 0:
        return df.dropDuplicates([primary_key_col]) if primary_key_col in df.columns else df.dropDuplicates()

    partition_col = primary_key_col if primary_key_col in df.columns else "pk_value"

    order_exprs = []

    for col_name in available_order:
        if col_name:
            order_exprs.append(F.col(col_name).desc_nulls_last())
    
    win = Window.partitionBy(partition_col).orderBy(order_exprs)

    return (
        df.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

def parse_payload(df, schema: StructType, table_name: str):
    if schema is None:
        return df
    df_parsed = df.withColumn("_p", F.from_json(F.col("payload_json"), schema))
    df_flat = df_parsed.select("*", "_p.*").drop("_p")

    for date_col in CDC_DATE_COLUMNS.get(table_name, []):
        if date_col in df_flat.columns:
            df_flat = df_flat.withColumn(date_col, _debezium_epoch_days_to_date(F.col(date_col)))
    
    for timestamp_col in CDC_TIMESTAMP_COLUMNS.get(table_name, []):
        if timestamp_col in df_flat.columns:
            df_flat = df_flat.withColumn(timestamp_col, _debezium_epoch_to_timestamp(F.col(timestamp_col)))

    return df_flat

def split_vault_and_mask_pii(df, key_cols: list[str], pii_cols: list[str], salt: str, is_cdc: bool = False, drop_raw_json: bool = False):
    available_pii_cols = [c for c in pii_cols if c in df.columns]
    df_processed = df
    df_vault: DataFrame | None = None
    
    if available_pii_cols:
        # 1. Tạo df_vault: chỉ lấy các cột định danh + pii (loại bỏ các cột khác), loại bỏ bản ghi đã xóa cứng
        seen: set[str] = set()
        vault_cols: list[str] = []
        for c in key_cols + available_pii_cols:
            if c in df.columns and c not in seen:
                seen.add(c)
                vault_cols.append(c)

        df_vault_src = df.filter(F.col("op") != F.lit("d")) if is_cdc else df
        df_vault = df_vault_src.select(*vault_cols)
        
        # 2. Băm các cột PII trong df_processed
        for available_pii_col_item in available_pii_cols:
            df_processed = df_processed.withColumn(available_pii_col_item, sha256_salted_col(F.col(available_pii_col_item), salt))

    # 3. Drop các cột JSON thô và _rn nếu có
    if drop_raw_json or bool(available_pii_cols):
        drop_cols_json = ["before_json", "after_json", "payload_json", "_p", "_rn"]
        available_drop_cols = [c for c in drop_cols_json if c in df_processed.columns]
        if available_drop_cols:
            df_processed = df_processed.drop(*available_drop_cols)
    
    return df_processed, df_vault

def transform_cdc_dataframe(df_raw, primary_key_col: str, pii_cols: list[str], salt: str, table_name: str):
    """
    Khử trùng CDC xác định theo LSN / ts_ms / kafka_offset,
    trả về (df_processed, df_pii_vault).
    """
    json_cols_to_extract = set(pii_cols)
    if primary_key_col and primary_key_col != "pk_value":
        json_cols_to_extract.add(primary_key_col)

    df_with_payload = df_raw.withColumn(
        "payload_json",
        F.when(F.col("op") == "d", F.col("before_json")).otherwise(F.col("after_json")),
    )

    schema = CDC_SCHEMAS.get(table_name)

    if schema:
        df_with_payload = parse_payload(df_with_payload, schema, table_name)
    else:
        for col_name in sorted(json_cols_to_extract):
            if col_name not in df_with_payload.columns:
                df_with_payload = df_with_payload.withColumn(
                    col_name,
                    F.get_json_object(F.col("payload_json"), f"$.{col_name}"),
                )

    dedup_key = primary_key_col if primary_key_col in df_with_payload.columns else "pk_value"

    # Khử trùng record
    df_dedup = _dedup_latest(
        df_with_payload,
        primary_key_col=dedup_key,
        order_cols=["change_seq_lsn", "source_ts_ms", "kafka_offset", "_ingest_ts"],
    ).withColumn("is_deleted", F.col("op") == F.lit("d"))

    # Tách pii_vault và băm sha-256 các cột PII:high
    df_processed, df_vault = split_vault_and_mask_pii(
        df_dedup,
        [dedup_key, "pk_value", "_batch_id", "_ingest_ts"],
        pii_cols,
        salt,
        is_cdc=True,
        drop_raw_json=(schema is not None)
    )

    return df_processed, df_vault


def transform_batch_dataframe(df_raw, primary_key_col: str, pii_cols: list[str], table_meta: dict, salt: str):
    """
    Khử trùng batch xác định (ưu tiên watermark_column -> _ingest_ts),
    tách pii_vault và băm SHA-256 các cột PII:high.
    """
    wm_col = table_meta.get("watermark_column")
    order_candidates = [c for c in [wm_col, "updated_at", "created_at", "_ingest_ts"] if c]
    # Xử lý khử trùng batch
    df_dedup = _dedup_latest(df_raw, primary_key_col=primary_key_col, order_cols=order_candidates)

    # Tách pii_vault và băm sha-256 các cột PII:high
    df_processed, df_vault = split_vault_and_mask_pii(
        df_dedup,
        [primary_key_col, "_batch_id", "_ingest_ts"],
        pii_cols,
        salt,
        is_cdc=False,
        drop_raw_json=False,
    )

    return df_processed, df_vault

def merge_cdc_to_delta_silver(
    spark: SparkSession,
    df_src: DataFrame,
    silver_path: str,
    primary_key_col: str
) -> None:
    "Upsert dữ liệu CDC đã khử trùng vào bảng Delta Silver."
    if not DeltaTable.isDeltaTable(spark, silver_path):
        df_src.write.format("delta").mode("overwrite").save(silver_path)
        return

    (
        DeltaTable.forPath(spark, silver_path)
        .alias("t")
        .merge(df_src.alias("s"), f"t.{primary_key_col} = s.{primary_key_col}")
        .whenMatchedUpdateAll(condition=CDC_NEWER_CONDITION)
        .whenNotMatchedInsertAll()
        .execute()
    )

def merge_vault_to_delta(
    spark: SparkSession,
    df_proc: DataFrame,
    df_vault: DataFrame | None,
    vault_path: str,
    primary_key_col: str,
) -> None:
    """
    Cập nhật PII Vault dạng Delta:
    1. Xóa cứng (GDPR) các khóa chính có is_deleted = True khỏi Vault.
    2. Upsert các bản ghi còn hoạt động vào Vault.
    """
    if DeltaTable.isDeltaTable(spark, vault_path):
        df_deleted_key = (
            df_proc.filter(F.col("is_deleted") == F.lit(True))
            .select(primary_key_col)
            .distinct()
        )

        if not df_deleted_key.isEmpty():
            (
                DeltaTable.forPath(spark, vault_path)
                .alias("t")
                .merge(
                    df_deleted_key.alias("d"),
                    f"t.{primary_key_col} = d.{primary_key_col}"
                )
                .whenMatchedDelete()
                .execute()
            )

    if df_vault is None or df_vault.isEmpty():
        return

    if not DeltaTable.isDeltaTable(spark, vault_path):
        df_vault.write.format("delta").mode("overwrite").save(vault_path)
        return

    (
        DeltaTable.forPath(spark, vault_path)
        .alias("t")
        .merge(df_vault.alias("s"), f"t.{primary_key_col} = s.{primary_key_col}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

def run_for_table(
    spark: SparkSession,
    table_name: str,
    table_meta: dict,
    pii_map: dict,
    process_date: str,
    batch_id: str,
    salt: str,
    dw_cfg: dict | None = None,
):
    mode = table_meta.get("mode", "")
    primary_key_col = table_meta["primary_key"][0]
    pii_cols = pii_map.get(table_name, [])

    raw_folder = "inc" if mode == 'incremental' else mode
    raw_path = f"hdfs://namenode:9000/datalake/raw/{raw_folder}/{table_name}"

    vault_path = f"hdfs://namenode:9000/datalake/pii_vault/{table_name}"
    processed_path = f"hdfs://namenode:9000/datalake/processed/{table_name}"

    if dw_cfg:
        log_batch_status(
            dw_cfg, batch_id, table_name, "PROCESSED", process_date, 0, "RUNNING"
        )

    raw_partition_path = f"{raw_path}/ingest_date={process_date}"

    try:
        if mode == "cdc":
            # if not DeltaTable.isDeltaTable(spark, raw_path):
            #     print(f"[SKIP] Chưa có bảng Delta Bronze cho {table_name} tại {raw_path}")

            #     if dw_cfg:
            #         log_batch_status(dw_cfg, batch_id, table_name, "PROCESSED", process_date, 0, "SUCCESS")
            #     return

            # silver_checkpoint_path = f"hdfs://namenode:9000/datalake/_checkpoints/processed_cdc/{table_name}"
            # total_merged_rows = 0

            # def _process_cdc_microbatch(batch_df: DataFrame, micro_batch_id: int) -> None:
            #     nonlocal total_merged_rows
            #     if batch_df.isEmpty():
            #         return
                
            #     batch_spark = batch_df.sparkSession
            #     df_proc, df_vault = transform_cdc_dataframe(
            #         batch_df, 
            #         primary_key_col, 
            #         pii_cols, 
            #         salt, 
            #         table_name
            #         )
            #     df_proc = df_proc.cache()
                
            #     try:
            #         batch_cnt = df_proc.count()
            #         merge_cdc_to_delta_silver(batch_spark, df_proc, processed_path, primary_key_col)

            #         if pii_cols:
            #             merge_vault_to_delta(
            #                 batch_spark, df_proc, df_vault, vault_path, primary_key_col
            #             )

            #         total_merged_rows += batch_cnt
            #         print(
            #             f"[DELTA MERGE] {table_name} | micro_batch={micro_batch_id} "
            #             f"| merged_keys={batch_cnt}"
            #         )
            #     finally:
            #         df_proc.unpersist()

            # query = (
            #     spark.readStream.format("delta")
            #     .option("maxBytesPerTrigger", "32m")  # Giới hạn 32MB/batch để tránh OOM
            #     .load(raw_path)
            #     .writeStream.foreachBatch(_process_cdc_microbatch)
            #     .option("checkpointLocation", silver_checkpoint_path)
            #     .trigger(availableNow=True)
            #     .start()
            # )
            # query.awaitTermination()

            # print(
            #     f"[=============PROCESSED DELTA] {table_name}: "
            #     f"merged {total_merged_rows} keys -> {processed_path}"
            # )
            # if dw_cfg:
            #     log_batch_status(
            #         dw_cfg,
            #         batch_id,
            #         table_name,
            #         "PROCESSED",
            #         process_date,
            #         total_merged_rows,
            #         "SUCCESS",
            #     )
            return
        else:
            raw_partition_path = f"{raw_path}/ingest_date={process_date}"
            try:
                df_raw = spark.read.option("basePath", raw_path).parquet(raw_partition_path)
            except Exception as exc:
                print(f"[SKIP] Chưa có dữ liệu Raw cho {table_name} ({raw_partition_path}): {exc}")
                if dw_cfg:
                    log_batch_status(
                        dw_cfg, batch_id, table_name, "PROCESSED", process_date, 0, "SUCCESS"
                    )
                return

            df_proc, df_vault = transform_batch_dataframe(df_raw, primary_key_col, pii_cols, table_meta, salt)
            if df_vault is not None:
                df_vault = df_vault.withColumn("process_date", F.lit(process_date))
                df_vault.write.mode("overwrite").partitionBy("process_date").parquet(vault_path)
                print(f"[=============VAULT] Đã ghi idempotent PII cho {table_name} (process_date={process_date})")

            df_proc = df_proc.withColumn("process_date", F.lit(process_date))
            df_proc.write.mode("overwrite").partitionBy("process_date").parquet(processed_path)

            row_cnt = df_proc.count()
            print(f"[=============PROCESSED] {table_name}: {row_cnt} dòng -> {processed_path}")

            if dw_cfg:
                log_batch_status(
                    dw_cfg, batch_id, table_name, "PROCESSED", process_date, row_cnt, "SUCCESS"
                )
    except Exception as exc:
        if dw_cfg:
            log_batch_status(
                dw_cfg, batch_id, table_name, "PROCESSED", process_date, 0, "FAILED", str(exc)
            )
        raise


if __name__ == "__main__":
    config_path = sys.argv[1] if len(sys.argv) > 1 else "/opt/configs/tables.yml"
    process_date = sys.argv[2] if len(sys.argv) > 2 else datetime.now().strftime("%Y-%m-%d")
    batch_id = sys.argv[3] if len(sys.argv) > 3 else f"proc_{process_date}"

    spark = build_spark_session("Credit_Lakehouse_Transform_Processed")
    try:
        cfg = load_tables_config(config_path)
        oltp_cfg = get_oltp_jdbc_config()
        dw_cfg = get_dw_jdbc_config()

        pii_map = fetch_pii_catalog_map(spark, oltp_cfg)
        print(f"[=============PII CATALOG] Cột PII:high theo bảng: {pii_map}")

        for tbl_name, tbl_meta in cfg.get("tables", {}).items():
            run_for_table(spark, tbl_name, tbl_meta, pii_map, process_date, batch_id, DEFAULT_SALT, dw_cfg)
    finally:
        spark.stop()