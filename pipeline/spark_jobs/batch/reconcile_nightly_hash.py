# FILE: pipeline/spark_jobs/batch/reconcile_nightly_hash.py
from __future__ import annotations

from datetime import datetime, timedelta
import json
import os
import sys
from urllib.parse import urlparse

sys.path.insert(0, "/opt/spark_jobs")

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DateType, DecimalType, TimestampType

from common.config_loader import (
    get_dw_jdbc_config,
    get_oltp_jdbc_config,
    load_tables_config,
)
from common.spark_session import build_spark_session

DEFAULT_SALT = os.getenv("PII_HASH_SALT", "BankCreditRiskLakehouseSalt2026")
MAX_LOGGED_MISMATCH_KEYS = 500

# Các cột kỹ thuật chỉ tồn tại ở tầng Lakehouse/Staging, loại khỏi phép so sánh row-hash
ETL_METADATA_COLS = {
    "entity",
    "pk_value",
    "op",
    "change_seq_lsn",
    "source_ts_ms",
    "before_json",
    "after_json",
    "payload_json",
    "kafka_partition",
    "kafka_offset",
    "_batch_id",
    "_ingest_ts",
    "_insert_ts",
    "_window_start",
    "_window_end",
    "ingest_date",
    "ingest_hour",
    "process_date",
    "is_deleted",
}


def _get_pg_conn(jdbc_cfg: dict):
    parsed = urlparse(jdbc_cfg["url"].replace("jdbc:", ""))
    props = jdbc_cfg["properties"]
    return psycopg2.connect(
        host=parsed.hostname,
        port=parsed.port or 5432,
        dbname=parsed.path.strip("/"),
        user=props["user"],
        password=props["password"],
    )


def fetch_pii_catalog_map(spark: SparkSession, oltp_cfg: dict) -> dict[str, list[str]]:
    """Đọc danh sách cột PII:high từ public.v_pii_catalog trên core_banking."""
    query = (
        "(SELECT table_name, column_name FROM public.v_pii_catalog "
        "WHERE pii_tag = 'PII:high') AS pii_src"
    )
    pii_map: dict[str, list[str]] = {}
    df_cat = spark.read.jdbc(
        url=oltp_cfg["url"],
        table=query,
        properties=oltp_cfg["properties"],
    )
    for row in df_cat.collect():
        pii_map.setdefault(row["table_name"], []).append(row["column_name"])
    return pii_map


def get_table_columns(jdbc_cfg: dict, schema_name: str, table_name: str) -> list[str]:
    """Lấy danh sách cột thực tế của bảng qua information_schema; trả về rỗng nếu chưa có bảng."""
    conn = _get_pg_conn(jdbc_cfg)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position;
                """,
                (schema_name, table_name),
            )
            return [r[0] for r in cur.fetchall()]
    finally:
        conn.close()


def sha256_salted_col(col_expr, salt: str):
    """Băm SHA-256 kèm salt khớp 100% logic tầng Processed."""
    return F.when(
        col_expr.isNotNull(),
        F.sha2(F.concat_ws("", col_expr.cast("string"), F.lit(salt)), 256),
    ).otherwise(F.lit(None).cast("string"))


def _canonical_col_expr(df: DataFrame, col_name: str):
    """Chuẩn hóa kiểu dữ liệu giữa OLTP và DW để băm dòng xác định, tránh lệch định dạng."""
    dtype = df.schema[col_name].dataType
    col_ref = F.col(col_name)
    if isinstance(dtype, DecimalType):
        norm = col_ref.cast("decimal(18,2)").cast("string")
    elif isinstance(dtype, TimestampType):
        norm = F.date_format(col_ref, "yyyy-MM-dd HH:mm:ss")
    elif isinstance(dtype, DateType):
        norm = F.date_format(col_ref, "yyyy-MM-dd")
    elif isinstance(dtype, BooleanType):
        norm = F.lower(col_ref.cast("string"))
    else:
        norm = col_ref.cast("string")
    return F.coalesce(norm, F.lit("__NULL__"))


def _attach_row_hash(df: DataFrame, compare_cols: list[str], alias: str) -> DataFrame:
    exprs = [_canonical_col_expr(df, c) for c in sorted(compare_cols)]
    return df.withColumn(alias, F.sha2(F.concat_ws("||", *exprs), 256))


def _select_time_filter_col(
    mode: str, table_meta: dict, oltp_cols: set[str], dw_cols: set[str]
) -> str | None:
    """Chọn cột thời gian để lọc cửa sổ 7 ngày; bảng danh mục nhỏ (full) đối soát toàn bảng."""
    if mode == "full":
        return None
    candidates = [
        table_meta.get("watermark_column"),
        "updated_at",
        "created_at",
    ]
    for col in candidates:
        if col and col in oltp_cols and col in dw_cols:
            return col
    return None


def _persist_reconciliation_result(
    dw_cfg: dict,
    business_date: str,
    table_name: str,
    window_days: int,
    src_cnt: int,
    dw_cnt: int,
    src_amt: float | None,
    dw_amt: float | None,
    mismatched_items: list[tuple[str, str]],
) -> str:
    """Ghi nhật ký vào etl_control.reconciliation_log và đẩy khóa lệch vào etl_control.resync_queue."""
    mismatch_cnt = len(mismatched_items)
    amount_ok = True
    if src_amt is not None and dw_amt is not None:
        amount_ok = abs(src_amt - dw_amt) < 0.01

    status = (
        "PASSED"
        if (mismatch_cnt == 0 and src_cnt == dw_cnt and amount_ok)
        else "FAILED_REQUEUED"
    )

    sample_keys = [
        {"pk": pk, "reason": reason}
        for pk, reason in mismatched_items[:MAX_LOGGED_MISMATCH_KEYS]
    ]

    conn = _get_pg_conn(dw_cfg)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO etl_control.reconciliation_log (
                    business_date,
                    table_name,
                    window_days,
                    source_row_count,
                    dw_row_count,
                    source_total_amount,
                    dw_total_amount,
                    hash_mismatch_count,
                    mismatched_keys,
                    status,
                    checked_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, CURRENT_TIMESTAMP);
                """,
                (
                    business_date,
                    table_name,
                    window_days,
                    src_cnt,
                    dw_cnt,
                    src_amt,
                    dw_amt,
                    mismatch_cnt,
                    json.dumps(sample_keys),
                    status,
                ),
            )

            if mismatched_items:
                queue_rows = [
                    (table_name, pk, reason, "PENDING")
                    for pk, reason in mismatched_items
                ]
                execute_values(
                    cur,
                    """
                    INSERT INTO etl_control.resync_queue (
                        table_name, pk_value, reason, status, created_at
                    )
                    VALUES %s
                    ON CONFLICT (table_name, pk_value, status) DO NOTHING;
                    """,
                    queue_rows,
                    template="(%s, %s, %s, %s, CURRENT_TIMESTAMP)",
                )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return status


def reconcile_table(
    spark: SparkSession,
    oltp_cfg: dict,
    dw_cfg: dict,
    table_name: str,
    table_meta: dict,
    pii_cols: list[str],
    business_date: str,
    window_days: int,
    salt: str,
) -> dict:
    mode = table_meta.get("mode", "")
    pk_col = table_meta["primary_key"][0]
    amount_col = table_meta.get("reconcile_amount_col")
    dw_table = f"src_{table_name}"

    oltp_cols = get_table_columns(oltp_cfg, "public", table_name)
    dw_cols = get_table_columns(dw_cfg, "staging", dw_table)
    if not dw_cols:
        print(f"[RECON SKIP] Chưa có bảng staging.{dw_table} trong credit_dw.")
        return {"table": table_name, "status": "SKIPPED", "mismatches": 0}

    oltp_col_set = set(oltp_cols)
    dw_col_set = set(dw_cols)
    common_cols = [
        c for c in oltp_cols if c in dw_col_set and c not in ETL_METADATA_COLS
    ]
    if pk_col not in common_cols:
        raise ValueError(f"Thiếu khóa chính '{pk_col}' ở bảng staging.{dw_table}")

    time_col = _select_time_filter_col(mode, table_meta, oltp_col_set, dw_col_set)
    select_cols_sql = ", ".join(f'"{c}"' for c in common_cols)

    oltp_where = "1=1"
    dw_where = "COALESCE(is_deleted, FALSE) = FALSE" if "is_deleted" in dw_col_set else "1=1"

    if time_col and window_days > 0:
        now_dt = datetime.now()
        win_start = (now_dt - timedelta(days=window_days)).strftime("%Y-%m-%d %H:%M:%S")
        win_end = now_dt.strftime("%Y-%m-%d %H:%M:%S")
        time_pred = f'"{time_col}" >= \'{win_start}\' AND "{time_col}" <= \'{win_end}\''
        oltp_where = f"{oltp_where} AND {time_pred}"
        dw_where = f"{dw_where} AND {time_pred}"

    oltp_query = f"(SELECT {select_cols_sql} FROM public.{table_name} WHERE {oltp_where}) AS src_q"
    dw_query = f"(SELECT {select_cols_sql} FROM staging.{dw_table} WHERE {dw_where}) AS dw_q"

    df_src = spark.read.jdbc(
        url=oltp_cfg["url"], table=oltp_query, properties=oltp_cfg["properties"]
    )
    df_dw = spark.read.jdbc(
        url=dw_cfg["url"], table=dw_query, properties=dw_cfg["properties"]
    )

    # Băm SHA-256 các cột PII:high phía OLTP để khớp với dữ liệu đã masking ở staging.src_*
    for pii_col in pii_cols:
        if pii_col in common_cols:
            dtype = df_src.schema[pii_col].dataType
            src_expr = (
                F.date_format(F.col(pii_col), "yyyy-MM-dd")
                if isinstance(dtype, DateType)
                else F.col(pii_col)
            )
            df_src = df_src.withColumn(pii_col, sha256_salted_col(src_expr, salt))

    df_src_hashed = (
        _attach_row_hash(df_src, common_cols, "src_hash")
        .select(
            F.col(pk_col).cast("string").alias("_pk"),
            F.col("src_hash"),
            *(
                [F.col(amount_col).cast("decimal(18,2)").alias("src_amt")]
                if amount_col and amount_col in common_cols
                else []
            ),
        )
        .cache()
    )
    df_dw_hashed = (
        _attach_row_hash(df_dw, common_cols, "dw_hash")
        .select(
            F.col(pk_col).cast("string").alias("_pk"),
            F.col("dw_hash"),
            *(
                [F.col(amount_col).cast("decimal(18,2)").alias("dw_amt")]
                if amount_col and amount_col in common_cols
                else []
            ),
        )
        .cache()
    )

    try:
        if amount_col and amount_col in common_cols:
            src_agg = df_src_hashed.agg(
                F.count("*").alias("cnt"),
                F.coalesce(F.sum("src_amt"), F.lit(0)).alias("amt"),
            ).collect()[0]
            dw_agg = df_dw_hashed.agg(
                F.count("*").alias("cnt"),
                F.coalesce(F.sum("dw_amt"), F.lit(0)).alias("amt"),
            ).collect()[0]
            src_cnt, src_amt = int(src_agg["cnt"]), float(src_agg["amt"])
            dw_cnt, dw_amt = int(dw_agg["cnt"]), float(dw_agg["amt"])
        else:
            src_cnt, src_amt = df_src_hashed.count(), None
            dw_cnt, dw_amt = df_dw_hashed.count(), None

        df_diff = (
            df_src_hashed.select("_pk", "src_hash")
            .join(df_dw_hashed.select("_pk", "dw_hash"), on="_pk", how="full_outer")
            .filter(
                F.col("src_hash").isNull()
                | F.col("dw_hash").isNull()
                | (F.col("src_hash") != F.col("dw_hash"))
            )
            .withColumn(
                "reason",
                F.when(F.col("dw_hash").isNull(), F.lit("MISSING_IN_DW"))
                .when(F.col("src_hash").isNull(), F.lit("EXTRA_IN_DW"))
                .otherwise(F.lit("HASH_MISMATCH")),
            )
            .select("_pk", "reason")
        )

        mismatched_items = [(r["_pk"], r["reason"]) for r in df_diff.collect()]
    finally:
        df_src_hashed.unpersist()
        df_dw_hashed.unpersist()

    status = _persist_reconciliation_result(
        dw_cfg=dw_cfg,
        business_date=business_date,
        table_name=table_name,
        window_days=window_days if time_col else 0,
        src_cnt=src_cnt,
        dw_cnt=dw_cnt,
        src_amt=src_amt,
        dw_amt=dw_amt,
        mismatched_items=mismatched_items,
    )

    amt_info = (
        f" | Amt OLTP={src_amt:,.2f} vs DW={dw_amt:,.2f}"
        if src_amt is not None and dw_amt is not None
        else ""
    )
    print(
        f"[NIGHTLY RECON] {table_name:<22} | Status={status:<15} | "
        f"Rows OLTP={src_cnt:,d} vs DW={dw_cnt:,d} | Mismatches={len(mismatched_items)}{amt_info}"
    )
    return {
        "table": table_name,
        "status": status,
        "mismatches": len(mismatched_items),
    }


if __name__ == "__main__":
    config_path = sys.argv[1] if len(sys.argv) > 1 else "/opt/configs/tables.yml"
    business_date = (
        sys.argv[2]
        if len(sys.argv) > 2
        else (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
    )
    window_days = int(sys.argv[3]) if len(sys.argv) > 3 else 7

    spark = build_spark_session("Credit_Lakehouse_Nightly_Hash_Reconciliation")
    try:
        cfg = load_tables_config(config_path)
        oltp_cfg = get_oltp_jdbc_config()
        dw_cfg = get_dw_jdbc_config()
        pii_map = fetch_pii_catalog_map(spark, oltp_cfg)

        total_mismatches = 0
        for tbl_name, tbl_meta in cfg.get("tables", {}).items():
            res = reconcile_table(
                spark=spark,
                oltp_cfg=oltp_cfg,
                dw_cfg=dw_cfg,
                table_name=tbl_name,
                table_meta=tbl_meta,
                pii_cols=pii_map.get(tbl_name, []),
                business_date=business_date,
                window_days=window_days,
                salt=DEFAULT_SALT,
            )
            total_mismatches += res["mismatches"]

        print(
            f"[NIGHTLY RECON SUMMARY] business_date={business_date} | "
            f"window_days={window_days} | total_mismatches={total_mismatches}"
        )
    finally:
        spark.stop()