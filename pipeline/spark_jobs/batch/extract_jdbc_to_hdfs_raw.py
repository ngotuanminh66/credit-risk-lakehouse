import sys
from datetime import datetime, timedelta

sys.path.insert(0, '/opt/spark_jobs')

from pyspark.sql import SparkSession, functions as F
from common.spark_session import build_spark_session
from common.config_loader import (
    load_tables_config,
    get_oltp_jdbc_config,
    get_dw_jdbc_config,
)

def get_current_business_date(spark: SparkSession, oltp_cfg: dict) -> str:
    df_state = spark.read.jdbc(
        url=oltp_cfg["url"],
        table="(SELECT current_business_date FROM public.system_state WHERE state_id = 1) AS st"
    )
    rows = df_state.collect()

    if not rows:
        return datetime.now().strftime("%Y-%m-%d")
    return str(rows[0]["current_business_date"])

def get_saved_watermark(spark: SparkSession, dw_config: dict, table_name: str) -> str:
    query = f"(SELECT last_value, last_business_date FROM etl_control.watermark  where table_name = '{table_name}') as wm"
    try:
        df_wm = spark.read.jdbc(
            url=dw_config["url"],
            table=query,
            properties=dw_config["properties"]
        )
        rows = df_wm.collect()
        if rows:
            return str(rows[0]["last_value"])
    except Exception as e:
        print(f"Error getting watermark for table {table_name}: {e}")
        pass
    return "1970-01-01 00:00:00"

def upsert_watermark( dw_cfg: dict, table_name: str, new_watermark_value: str, business_date: str, batch_id: str):
    """
    Ghi đè hoặc cập nhật mốc watermark mới nhất vào bảng etl_control.watermark trong DW.
    Sử dụng lệnh UPSERT (INSERT ... ON CONFLICT DO UPDATE).
    """
    import psycopg2
    
    # Parse JDBC URL để lấy thông tin kết nối thuần psycopg2 ghi vào Postgres DW
    # jdbc:postgresql://postgres-dw:5432/credit_dw -> host=postgres-dw, dbname=credit_dw
    url_parts = dw_cfg["url"].replace("jdbc:postgresql://", "").split("/")
    host_port = url_parts[0].split(":")
    host = host_port[0]
    port = int(host_port[1]) if len(host_port) > 1 else 5432
    dbname = url_parts[1]
    
    props = dw_cfg["properties"]
    
    conn = psycopg2.connect(
        host=host,
        port=port,
        database=dbname,
        user=props["user"],
        password=props["password"]
    )
    cursor = conn.cursor()
    
    try:
        upsert_query = """
            INSERT INTO etl_control.watermark (table_name, mode, last_value, last_business_date, last_batch_id, updated_at)
            VALUES (%s, 'incremental', %s, %s, %s, CURRENT_TIMESTAMP)
            ON CONFLICT (table_name) 
            DO UPDATE SET 
                last_value = EXCLUDED.last_value,
                last_business_date = EXCLUDED.last_business_date,
                last_batch_id = EXCLUDED.last_batch_id,
                updated_at = CURRENT_TIMESTAMP;
        """
        cursor.execute(upsert_query, (table_name, new_watermark_value, business_date, batch_id))
        conn.commit()
        print(f"[WATERMARK] Đã cập nhật watermark thành công cho bảng {table_name} -> {new_watermark_value}")
    except Exception as e:
        conn.rollback()
        print(f"[ERROR] Không thể cập nhật watermark cho {table_name}: {e}")
    finally:
        cursor.close()
        conn.close()

def extract_incremental_table(
    spark: SparkSession,
    oltp_cfg: dict,
    dw_config: dict,
    table_name: str,
    table_meta: dict,
    interval_start: datetime,
    interval_end: datetime,
    batch_id: str,
):
    wm_col = table_meta["watermark_column"]
    part_col = table_meta["partition_column"]
    lookback_hours = int(table_meta.get("lookback_hours", 2))

    saved_wm_str = get_saved_watermark(spark, dw_config, table_name)
    saved_wm_dt = datetime.fromisoformat(saved_wm_str)

    # Nếu lần đầu chạy (watermark = 1970), lấy từ 1970; ngược lại lấy min(interval_start, saved_wm) trừ đi lookback
    effective_base_dt = min(interval_start, saved_wm_dt) if saved_wm_dt.year > 1970 else interval_start
    lower_ts_str = (
        (effective_base_dt - timedelta(hours=lookback_hours)).strftime("%Y-%m-%d %H:%M:%S")
    )
    upper_ts_str = (
        interval_end.strftime("%Y-%m-%d %H:%M:%S")
    )

    # Tìm min/max của khóa phân vùng trong cửa sổ thời gian để chia 4 kết nối JDBC đều nhau
    bounds_query = f"""(
        SELECT
            COALESCE(MIN({part_col}), 1) AS min_id,
            COALESCE(MAX({part_col}), 1) AS max_id,
            COUNT(*) AS cnt
        FROM public.{table_name}
        WHERE {wm_col} >= '{lower_ts_str}'
          AND {wm_col} < '{upper_ts_str}'
    ) AS bounds_sub"""

    bounds_row = spark.read.jdbc(
        url=oltp_cfg["url"],
        table=bounds_query,
        properties=oltp_cfg["properties"]
    ).collect()[0]

    min_id = int(bounds_row["min_id"])
    max_id = int(bounds_row["max_id"])
    row_cnt = int(bounds_row["cnt"])

    print(
        f"[INC EXTRACT] Table={table_name} | Window=[{lower_ts_str} -> {upper_ts_str}) | "
        f"Matching rows={row_cnt} | ID range=[{min_id}, {max_id}]"
    )

    if row_cnt == 0:
        print(f"[INC EXTRACT] No new records for {table_name} in window, skipping read.")
        return

    sub_query = f"""
    (
        SELECT
            *
        FROM public.{table_name}
        WHERE 
            {wm_col} >= '{lower_ts_str}'
            AND {wm_col} <= '{upper_ts_str}'
    ) AS inc_{table_name}"""

    df_inc = spark.read.jdbc(
        url=oltp_cfg["url"],
        table=sub_query,
        properties=oltp_cfg["properties"],
        lowerBound=min_id,
        upperBound=max(max_id, min_id + 1),
        numPartitions=4,
        column=part_col
    )
    
    ingest_date = interval_end.strftime("%Y-%m-%d")
    ingest_hour = interval_end.strftime("%H")
    hdfs_path = f"hdfs://namenode:9000/datalake/raw/inc/{table_name}"
    
    df_enriched = (
        df_inc
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_window_start", F.lit(lower_ts_str))
        .withColumn("_window_end", F.lit(upper_ts_str))
        .withColumn("ingest_date", F.lit(ingest_date))
        .withColumn("ingest_hour", F.lit(ingest_hour))
    )

    df_enriched.write.mode("overwrite").partitionBy("ingest_date", "ingest_hour").parquet(hdfs_path)

    
    upsert_watermark(
        dw_cfg=dw_cfg,
        table_name=table_name,
        new_watermark_value=upper_ts_str,
        business_date=ingest_date,
        batch_id=batch_id,
    )

    print(f"[INC EXTRACT] Saved {table_name} to {hdfs_path}/ingest_date={ingest_date}/ingest_hour={ingest_hour}")


def extract_full_table(
    spark: SparkSession,
    table_name: str,
    oltp_cfg: dict,
    dw_cfg: dict,
    batch_id: str,
    interval_end: datetime,
):
    ingest_date = interval_end.strftime("%Y-%m-%d")
    hdfs_path = f"hdfs://namenode:9000/datalake/raw/full/{table_name}"

    df_full = spark.read.jdbc(
        url=oltp_cfg["url"],
        table=f"public.{table_name}",
        properties=oltp_cfg["properties"]
    )

    df_enriched = (
        df_full
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("ingest_date", F.lit(ingest_date))
    )

    df_enriched.coalesce(1).write.mode("overwrite").partitionBy("ingest_date").parquet(hdfs_path)
    
    print(f"[FULL EXTRACT] Saved {table_name} to {hdfs_path}/ingest_date={ingest_date}")

    upsert_watermark(
        dw_cfg=dw_cfg,
        table_name=table_name,
        new_watermark_value=ingest_date,
        business_date=ingest_date,
        batch_id=batch_id,
    )

if __name__ == "__main__":
    config_path = sys.argv[1] if len(sys.argv) > 1 else "/opt/configs/tables.yml"
    now_dt = datetime.now()
    start_iso = sys.argv[2] if len(sys.argv) > 2 else (now_dt - timedelta(hours=1)).isoformat()
    end_iso = sys.argv[3] if len(sys.argv) > 3 else now_dt.isoformat()
    batch_id = sys.argv[4] if len(sys.argv) > 4 else f"batch_{now_dt.strftime('%Y%m%d_%H%M')}"

    interval_start = datetime.fromisoformat(start_iso.replace("Z", ""))
    interval_end = datetime.fromisoformat(end_iso.replace("Z", ""))

    spark = build_spark_session("Credit_Lakehouse_JDBC_Batch_Raw")
    cfg = load_tables_config(config_path)
    dw_cfg = get_dw_jdbc_config()
    oltp_cfg = get_oltp_jdbc_config()

    for table_name, table_meta in cfg["tables"].items():
        mode = table_meta.get("mode")
        if mode == "incremental":
            extract_incremental_table(spark, oltp_cfg, dw_cfg, table_name, table_meta, interval_start, interval_end, batch_id)
        elif mode == "full":
            extract_full_table(spark, table_name, oltp_cfg, dw_cfg, batch_id, interval_end)
    spark.stop()
        
    