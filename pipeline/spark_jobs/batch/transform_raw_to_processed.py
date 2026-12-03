# FILE: pipeline/spark_jobs/batch/transform_raw_to_processed.py
from __future__ import annotations
from pyspark.sql.types import StructType
from datetime import datetime
import os
import sys

sys.path.insert(0, "/opt/spark_jobs")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common.spark_session import build_spark_session
from common.config_loader import load_tables_config, get_oltp_jdbc_config, get_dw_jdbc_config
from common.etl_logger import log_batch_status
from common.cdc_schemas import CDC_SCHEMAS

DEFAULT_SALT = os.getenv("PII_HASH_SALT", "BankCreditRiskLakehouseSalt2026")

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

def parse_payload(df, schema: StructType):
    if schema is None:
        return df
    df_parsed = df.withColumn("_p", F.from_json(F.col("payload_json"), schema))
    return df_parsed.select("*", "_p.*").drop("_p")

def split_vault_and_mask_pii(df, key_cols: list[str], pii_cols: list[str], salt: str, is_cdc: bool = False):
    available_pii_cols = [c for c in pii_cols if c in df.columns]
    if not available_pii_cols:
        return df, None
    
    # 1. Tạo df_vault: chỉ lấy các cột định danh + pii, loại bỏ bản ghi đã xóa cứng
    available_key_cols = [c for c in key_cols if c in df.columns]
    vault_cols = available_key_cols + available_pii_cols
    
    df_vault_src = df.filter(F.col("op") != F.lit("d")) if is_cdc else df
    df_vault = df_vault_src.select(*vault_cols)
    
    # 2. Băm các cột PII trong df_processed
    df_processed = df
    for available_pii_col_item in available_pii_cols:
        df_processed = df_processed.withColumn(available_pii_col_item, sha256_salted_col(F.col(available_pii_col_item), salt))

    # 3. Drop các cột JSON thô và _rn nếu có
    drop_cols_json = ["before_json", "after_json", "payload_json", "_p", "_rn"]
    available_drop_cols_json = [c for c in drop_cols_json if c in df_processed.columns]
    df_processed = df_processed.drop(*available_drop_cols_json)
    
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
        df_with_payload = parse_payload(df_with_payload, schema)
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
        is_cdc=True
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
        is_cdc=False
    )

    return df_processed, df_vault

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

    raw_path_map = {
        "cdc": f"hdfs://namenode:9000/datalake/raw/cdc/{table_name}",
        "incremental": f"hdfs://namenode:9000/datalake/raw/inc/{table_name}",
        "full": f"hdfs://namenode:9000/datalake/raw/full/{table_name}",
    }
    raw_path = raw_path_map.get(mode)
    if not raw_path:
        return

    if dw_cfg:
        log_batch_status(
            dw_cfg, batch_id, table_name, "PROCESSED", process_date, 0, "RUNNING"
        )

    raw_partition_path = f"{raw_path}/ingest_date={process_date}"

    try:
        df_raw = spark.read.option("basePath", raw_path).parquet(raw_partition_path)
    except Exception as exc:
        print(f"[=============SKIP] Không đọc được Raw cho {table_name} ({raw_partition_path}): {exc}")
        if dw_cfg:
            log_batch_status(
                dw_cfg, batch_id, table_name, "PROCESSED", process_date, 0, "SUCCESS"
            )
        return

    try:
        if mode == "cdc":
            df_proc, df_vault = transform_cdc_dataframe(df_raw, primary_key_col, pii_cols, salt, table_name)
        else:
            df_proc, df_vault = transform_batch_dataframe(df_raw, primary_key_col, pii_cols, table_meta, salt)

        vault_path = f"hdfs://namenode:9000/datalake/pii_vault/{table_name}"
        processed_path = f"hdfs://namenode:9000/datalake/processed/{table_name}"

        if df_vault is not None:
            df_vault.withColumn("process_date", F.lit(process_date)).write.mode("overwrite").partitionBy("process_date").parquet(vault_path)
            print(f"[=============VAULT] Đã ghi idempotent PII cho {table_name} (process_date={process_date})")
        df_proc.withColumn("process_date", F.lit(process_date)).write.mode("overwrite").partitionBy("process_date").parquet(processed_path)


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
# from pyspark import Row
# import os
# import sys

# sys.path.insert(0, "/opt/spark_jobs")

# from pyspark.sql import SparkSession, functions as F
# from pyspark.sql.window import Window
# from common.spark_session import build_spark_session
# from common.config_loader import load_tables_config, get_oltp_jdbc_config, get_dw_jdbc_config
# from common.etl_logger import log_batch_status

# DEFAULT_SALT = os.getenv('PII_HASH_SALT', 'CreditRiskPipelineDefaultSalt2026')

# def fetch_pii_catalog_map(spark: SparkSession, oltp_cfg: dict) -> dict:
#     """Đọc danh sách cột PII:high từ view public.v_pii_catalog trên core_banking."""
#     query = "(SELECT table_name, column_name, pii_tag FROM public.v_pii_catalog WHERE pii_tag = 'PII:high')"
    
#     try:
#         df_catalog = spark.read.jdbc(
#             url=oltp_cfg["url"],
#             properties=oltp_cfg["properties"],
#             table=query
#         )

#         rows = df_catalog.collect()
#         if len(rows) == 0:
#             return {}
        
#         pii_map = {}
#         for row in rows:
#             column_name = row["column_name"]
#             table_name = row["table_name"]
#             pii_map.setdefault(table_name, [])

#             if column_name not in pii_map[table_name]:
#                 pii_map[table_name].append(column_name)
#         return pii_map
#     except Exception as e:
#         raise RuntimeError(f"Không đọc được v_pii_catalog, dừng job để tránh lộ PII: {e}") from e

# def sha256_salted_col(col_expr, salt: str) -> F.Column:
#     """Tạo Column biểu thức SHA256 được salted."""
#     return F.when(
#         col_expr.isNull(),
#         F.lit(None).cast("string")
#     ).otherwise(
#         F.sha2(F.concat_ws("", col_expr.cast("string"), F.lit(salt)), 256)
#     )

# def transfrom_cdc_dataframe(df, primary_key_col: str, pii_cols: list[str], salt: str):
#     """
#     Khử trùng sự kiện CDC theo LSN/ts mới nhất, trích xuất cột từ after_json/before_json,
#     trả về (df_processed, df_pii_vault).
#     """
#     json_cols_to_extract = set(pii_cols)
#     return None, None

# def transfrom_batch_dataframe(df, primary_key_col: str, pii_cols: list[str], salt: str):
#     return None, None

# def run_for_table(spark: SparkSession, table_name: str, table_meta: dict, pii_map: dict, process_date: str, batch_id: str, salt: str, dw_cfg: dict | None = None):
#     mode = table_meta.get("mode")
#     primary_key_col = table_meta["primary_key"][0]
#     pii_cols = pii_map.get(table_name, [])

#     path_mode = (
#         "cdc" if mode == "cdc"
#         else "inc" if mode == "incremental"
#         else "full"
#     )

#     raw_path = f"hdfs://namenode:9000/datalake/raw/{path_mode}/{table_name}"

#     if not raw_path:
#         return

#     if dw_cfg:
#         log_batch_status(
#             dw_cfg,
#             batch_id,
#             table_name,
#             "PROCESSED",
#             process_date,
#             0,
#             "RUNNING"
#         )

#     try:
#         df_raw = spark.read.parquet(raw_path)
#         df_proc = None
#         df_vault = None

#         if mode == "cdc":
#             df_proc, df_vault = transfrom_cdc_dataframe(df_raw, primary_key_col, pii_cols, salt)
#         elif mode in ("incremental", "full"):
#             df_proc, df_vault = transfrom_batch_dataframe(df_raw, primary_key_col, pii_cols, salt)

#         if df_proc is None or df_vault is None:
#             raise RuntimeError(f"Không đọc được raw_path {raw_path}")

#         df_proc_out = df_proc.withColumn("process_date", F.lit(process_date))
#         process_path = f"hdfs://namenode:9000/datalake/processed/{table_name}"

#         df_proc_out.write.mode("overwrite").partitionBy("process_date").parquet(process_path)

#         if df_vault is not None:
#             vault_path = f"hdfs://namenode:9000/datalake/pii_vault/{table_name}"
#             df_vault.withColumn("process_date", F.lit(process_date))
#             df_vault.write.mode("append").partitionBy("process_date").parquet(vault_path)
#             print(f"[=============✓] PII Vault path: {vault_path}")
#         else:
#             print(f"[=============✓] No PII columns found in table: {table_name}")

#         row_cnt = df_proc_out.count()
#         print(f"[=============✓] Record count: {row_cnt}")

#         if dw_cfg:
#             log_batch_status(
#                 dw_cfg,
#                 batch_id,
#                 table_name,
#                 "PROCESSED",
#                 process_date,
#                 row_cnt,
#                 "SUCCESS"
#             )


#     except Exception as e:
#         if dw_cfg:
#             log_batch_status(
#                 dw_cfg,
#                 batch_id,
#                 table_name,
#                 "PROCESSED",
#                 process_date,
#                 0,
#                 "FAILED"
#             )
#         raise RuntimeError(f"Không đọc được raw_path {raw_path}, dừng job để tránh lộ PII: {e}") from e

# if __name__ == "__main__":
#     config_path = sys.argv[1] if len(sys.argv) > 1 else "/opt/configs/tables.yml"
#     process_date = sys.argv[2] if len(sys.argv) > 2 else "2026-11-13"
#     batch_id = sys.argv[3] if (len(sys.argv) > 3) else f"proc_{process_date}"

#     spark = build_spark_session("Credit_Lakehouse_Transform_Processed")
#     cfg = load_tables_config(config_path)

#     oltp_cfg = get_oltp_jdbc_config()
#     dw_cfg = get_dw_jdbc_config()

#     pii_map = fetch_pii_catalog_map(spark, oltp_cfg)

#     table_configs = cfg.get("tables", {})

#     for table_name, column_names in table_configs.items():
#         run_for_table(
#             spark,
#             table_name,
#             column_names,
#             pii_map,
#             process_date,
#             batch_id,
#             DEFAULT_SALT,
#             dw_cfg
#         )

#     spark.stop()

    # TODO: Implement logic to transfer and mask data here