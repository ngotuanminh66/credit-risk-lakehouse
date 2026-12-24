# FILE: pipeline/spark_jobs/batch/reconcile_and_load_staging.py
from __future__ import annotations
from pyspark.sql import DataFrame
import psycopg2
import sys
from datetime import datetime
from urllib.parse import urlparse

sys.path.insert(0, "/opt/spark_jobs")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from common.spark_session import build_spark_session
from common.config_loader import load_tables_config, get_dw_jdbc_config
from common.etl_logger import log_batch_status

def read_hdfs_parquet_safe(spark: SparkSession, path: str):
    """Đọc Parquet từ HDFS; trả về None nếu thư mục chưa tồn tại."""
    try:
        return spark.read.parquet(path)
    except Exception as exc:
        print(f"[SKIP] Không đọc được đường dẫn {path}: {exc}")
        return None

def read_hdfs_delta_safe(spark: SparkSession, path: str):
    """Đọc bảng Delta từ HDFS; trả về None nếu chưa tồn tại."""
    try:
        return spark.read.format("delta").load(path)
    except Exception as exc:
        print(f"[SKIP] Không đọc được Delta {path}: {exc}")
        return None

def _get_psycopg2_conn(dw_cfg: dict):
    parsed = urlparse(dw_cfg["url"].replace("jdbc:", ""))
    props = dw_cfg["properties"]
    return psycopg2.connect(
        host=parsed.hostname,
        port=parsed.port or 5432,
        dbname=parsed.path.strip("/"),
        user=props["user"],
        password=props["password"],
    )

def _jdbc_write_options(dw_cfg: dict) -> tuple[str, dict[str, str]]:
    """Tối ưu chuỗi kết nối JDBC PostgreSQL với reWriteBatchedInserts=true."""
    base_url = dw_cfg["url"]
    sep = "&" if "?" in base_url else "?"
    opt_url = (
        base_url
        if "reWriteBatchedInserts" in base_url
        else f"{base_url}{sep}reWriteBatchedInserts=true"
    )
    props = dict(dw_cfg["properties"])
    props["batchsize"] = "5000"
    props["isolationLevel"] = "READ_COMMITTED"
    return opt_url, props

def reconcile_casa_vs_repayments(spark: SparkSession, process_date: str) -> dict:
    """
    Đối soát sổ cái giữa tổng tiền trả nợ (loan_repayments) và
    tổng bút toán trích nợ trả vay trên CASA (account_transactions).
    """
    rep_path = f"hdfs://namenode:9000/datalake/processed/loan_repayments/process_date={process_date}"
    txn_path = f"hdfs://namenode:9000/datalake/processed/account_transactions/process_date={process_date}"

    df_rep = read_hdfs_parquet_safe(spark, rep_path)
    df_txn = read_hdfs_parquet_safe(spark, txn_path)

    if df_rep is None or df_txn is None:
        print("[RECONCILE WARN] Thiếu dữ liệu loan_repayments hoặc account_transactions, bỏ qua đối soát.")
        return {"status": "SKIPPED", "diff": 0.0}

    # Tổng tiền thu nợ 
    total_repayment = (
        df_rep.agg(F.coalesce(F.sum(F.col("amount").cast("decimal(18,2)")), F.lit(0)).alias("s"))
        .collect()[0]["s"]
    )

    # Lọc các bút toán trả nợ trên tài khoản CASA (nếu có cột txn_type)
    df_txn_repay = df_txn
    if "txn_type" in df_txn.columns:
        df_txn_repay = df_txn.filter(F.upper(F.col("txn_type")) == "LOAN_REPAYMENT_DEBIT")

    total_casa_debit = (
        df_txn_repay.agg(F.coalesce(F.sum(F.abs(F.col("amount").cast("decimal(18,2)"))), F.lit(0)).alias("s"))
        .collect()[0]["s"]
    )

    diff = float(total_repayment) - float(total_casa_debit)
    status = "PASSED" if abs(diff) < 0.01 else "WARNING_DIFF"

    print(
        f"[LEDGER RECONCILE] Date={process_date} | "
        f"Repayments={total_repayment:,.2f} | CASA_Debit={total_casa_debit:,.2f} | "
        f"Diff={diff:,.2f} | Status={status}"
    )
    return {
        "status": status,
        "total_repayment": float(total_repayment),
        "total_casa_debit": float(total_casa_debit),
        "diff": diff,
    }

def write_df_to_dw(df: DataFrame, dw_cfg: dict, full_table_name: str) -> None:
    """Ghi đè toàn bảng vào PostgreSQL DW bằng TRUNCATE (bảo toàn views và RBAC grants)."""
    opt_url, props = _jdbc_write_options(dw_cfg)
    (
        df.coalesce(2)
        .write.format("jdbc")
        .mode("overwrite")
        .option("url", opt_url)
        .option("dbtable", full_table_name)
        .option("truncate", "true")
        .options(**props)
        .save()
    )

def upsert_incremental_to_dw(
    df: DataFrame, dw_cfg: dict, schema_name: str, table_name: str, pk_col: str, col_wm: str
) -> None:
    """
    Nạp Incremental vào PostgreSQL DW theo mẫu Temp Table -> ON CONFLICT DO UPDATE:
    - Giữ nguyên lịch sử các ngày trước trong staging.
    - Bảo toàn views dbt phụ thuộc.
    - Chạy lại nhiều lần hoàn toàn idempotent.
    """
    opt_url, props = _jdbc_write_options(dw_cfg)
    target_table = f"{schema_name}.{table_name}"
    tmp_table = f"{schema_name}._tmp_{table_name}"
    cols = df.columns

    # 1. Ghi delta batch vào bảng tạm
    (
        df.coalesce(2)
        .write.format("jdbc")
        .mode("overwrite")
        .option("url", opt_url)
        .option("dbtable", tmp_table)
        .options(**props)
        .save()
    )

    # 2. Tạo bảng đích (nếu chưa có) + Unique Index trên PK + UPSERT + Xóa bảng tạm
    col_list_sql = ", ".join(f'"{c}"' for c in cols)
    non_pk_cols = [c for c in cols if c != pk_col]
    if non_pk_cols:
        update_set_sql = ", ".join(
            f'"{c}" = EXCLUDED."{c}"' for c in non_pk_cols
        )
        where_clause = ""
        if col_wm and col_wm in cols:
            where_clause = (
                f' WHERE EXCLUDED."{col_wm}" >= {target_table}."{col_wm}" '
                f'OR {target_table}."{col_wm}" IS NULL'
            )
        conflict_action = f'ON CONFLICT ("{pk_col}") DO UPDATE SET {update_set_sql}{where_clause}'
    else:
        conflict_action = f'ON CONFLICT ("{pk_col}") DO NOTHING'

    idx_name = f"uq_{table_name}_{pk_col}"

    conn = _get_psycopg2_conn(dw_cfg)
    try:
        with conn.cursor() as cur:
            upsert_sql = f"""
                CREATE TABLE IF NOT EXISTS {target_table} (LIKE {tmp_table});

                CREATE UNIQUE INDEX IF NOT EXISTS "{idx_name}" ON {target_table} ("{pk_col}");

                INSERT INTO {target_table} ({col_list_sql}) 
                SELECT {col_list_sql} FROM {tmp_table}
                {conflict_action};

                DROP TABLE IF EXISTS {tmp_table}
            """
            cur.execute(upsert_sql)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def load_table_to_staging_and_vault(
    spark: SparkSession,
    dw_cfg: dict,
    table_name: str,
    process_date: str,
    batch_id: str,
    mode: str,
    table_meta: dict,
):
    if mode == "cdc":
        proc_path = f"hdfs://namenode:9000/datalake/processed/{table_name}"
        vault_path = f"hdfs://namenode:9000/datalake/pii_vault/{table_name}"
        df_proc = read_hdfs_delta_safe(spark, proc_path)
        df_vault = read_hdfs_delta_safe(spark, vault_path)
    else:
        proc_path = f"hdfs://namenode:9000/datalake/processed/{table_name}/process_date={process_date}"
        vault_path = f"hdfs://namenode:9000/datalake/pii_vault/{table_name}/process_date={process_date}"
        df_proc = read_hdfs_parquet_safe(spark, proc_path)
        df_vault = read_hdfs_parquet_safe(spark, vault_path)

    # 1. Nạp tầng PROCESSED -> staging.stg_{table_name}
    if df_proc is not None:
        log_batch_status(
            dw_cfg, batch_id, table_name, "STAGING", process_date, 0, "RUNNING"
        )
        df_proc_cached = df_proc.cache()
        try:
            row_cnt = df_proc_cached.count()
            target_stg = f"src_{table_name}"
            if mode == "incremental":
                upsert_incremental_to_dw(
                    df_proc_cached, dw_cfg, "staging", f"{target_stg}", table_meta.get("primary_key", "")[0], table_meta.get("watermark_column", "")
                )
                print(
                    f"[STAGING UPSERT] {row_cnt:,d} dòng -> {target_stg}"
                )
            else:
                write_df_to_dw(df_proc_cached, dw_cfg, f"staging.{target_stg}")
                print(
                        f"[STAGING REPLACE] {row_cnt:,d} dòng -> {target_stg}"
                    )
            log_batch_status(
                dw_cfg, batch_id, table_name, "STAGING", process_date, row_cnt, "SUCCESS"
            )
        except Exception as exc:
            log_batch_status(
                dw_cfg, batch_id, table_name, "STAGING", process_date, 0, "FAILED", str(exc)
            )
            raise
        finally:
            df_proc_cached.unpersist()

    # 2. Nạp tầng PII_VAULT (nếu bảng có dữ liệu nhạy cảm) -> pii_vault.vault_{table_name}
    if df_vault is not None:
        df_vault_cached = df_vault.cache()
        try:
            vault_cnt = df_vault_cached.count()
            vault_table = f"vault_{table_name}"
            if mode == "incremental":
                upsert_incremental_to_dw(
                    df_vault_cached, dw_cfg, "pii_vault", vault_table, table_meta.get("primary_key", "")[0], table_meta.get("watermark_column", "")
                )
            else:
                write_df_to_dw(
                    df_vault_cached, dw_cfg, f"pii_vault.{vault_table}"
                )
            print(
                f"[PII VAULT DW] Đã cô lập {vault_cnt:,d} dòng nhạy cảm -> pii_vault.{vault_table}"
            )
        finally:
            df_vault_cached.unpersist()

if __name__ == "__main__":
    config_path = sys.argv[1] if len(sys.argv) > 1 else "/opt/configs/tables.yml"
    process_date = sys.argv[2] if len(sys.argv) > 2 else datetime.now().strftime("%Y-%m-%d")
    batch_id = sys.argv[3] if len(sys.argv) > 3 else f"stg_{process_date}"

    spark = build_spark_session("Credit_Lakehouse_Reconcile_And_Load_Staging")
    cfg = load_tables_config(config_path)
    dw_cfg = get_dw_jdbc_config()

    # Bước 1: Đối soát sổ cái CASA <-> Thu nợ
    reconcile_casa_vs_repayments(spark, process_date)

    # Bước 2: Nạp toàn bộ các bảng trong tables.yml vào staging & pii_vault
    for tbl_name, tbl_conf in cfg.get("tables", {}).items():
        load_table_to_staging_and_vault(spark, dw_cfg, tbl_name, process_date, batch_id, mode=tbl_conf["mode"], table_meta=tbl_conf)

    spark.stop()