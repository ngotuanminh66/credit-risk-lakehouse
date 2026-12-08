# FILE: pipeline/spark_jobs/batch/reconcile_and_load_staging.py
import sys
from datetime import datetime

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


def write_df_to_dw(df, dw_cfg: dict, full_table_name: str):
    """Ghi DataFrame vào PostgreSQL DW với truncate=true để bảo toàn views và grants."""
    props = dict(dw_cfg["properties"])
    props["batchsize"] = "5000"

    (
        df.coalesce(4)
        .write.format("jdbc")
        .mode("overwrite")
        .option("url", dw_cfg["url"])
        .option("dbtable", full_table_name)
        .option("truncate", "true")
        .options(**props)
        .save()
    )


def load_table_to_staging_and_vault(
    spark: SparkSession,
    dw_cfg: dict,
    table_name: str,
    process_date: str,
    batch_id: str,
    mode: str,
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
        try:
            row_cnt = df_proc.count()
            target_stg = f"staging.stg_{table_name}"
            write_df_to_dw(df_proc, dw_cfg, target_stg)
            print(f"[STAGING] Đã nạp {row_cnt} dòng -> {target_stg}")
            log_batch_status(
                dw_cfg, batch_id, table_name, "STAGING", process_date, row_cnt, "SUCCESS"
            )
        except Exception as exc:
            log_batch_status(
                dw_cfg, batch_id, table_name, "STAGING", process_date, 0, "FAILED", str(exc)
            )
            raise

    # 2. Nạp tầng PII_VAULT (nếu bảng có dữ liệu nhạy cảm) -> pii_vault.vault_{table_name}
    if df_vault is not None:
        target_vault = f"pii_vault.vault_{table_name}"
        vault_cnt = df_vault.count()
        write_df_to_dw(df_vault, dw_cfg, target_vault)
        print(f"[PII VAULT DW] Đã cô lập {vault_cnt} dòng nhạy cảm -> {target_vault}")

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
    # for tbl_name, tbl_conf in cfg.get("tables", {}).items():
    #     load_table_to_staging_and_vault(spark, dw_cfg, tbl_name, process_date, batch_id, mode=tbl_conf["mode"])

    spark.stop()