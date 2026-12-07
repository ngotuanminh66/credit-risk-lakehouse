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
from common.etl_logger import log_batch_status

def get_db_info(dw_config: dict) -> dict:
    url_parts = dw_config["url"].replace("jdbc:postgresql://", "").split("/")
    host_port = url_parts[0].split(":")
    host = host_port[0]
    port = int(host_port[1]) if len(host_port) > 1 else 5432
    dbname = url_parts[1]
    
    props = dw_config["properties"]
    
    return {
        "host": host,
        "port": port,
        "database": dbname,
        "user": props["user"],
        "password": props["password"]
    }

def get_current_business_date(oltp_cfg: dict) -> str:
    """
    Lấy business_date hiện tại từ bảng public.system_state trong OLTP.
    """

    db_info = get_db_info(oltp_cfg)

    import psycopg2
    
    conn = psycopg2.connect(
        host=db_info["host"],
        port=db_info["port"],
        database=db_info["database"],
        user=db_info["user"],
        password=db_info["password"]
    )
    cursor = conn.cursor()

    try:
        cursor.execute("SELECT current_business_date FROM public.system_state WHERE state_id = 1")
        rows = cursor.fetchone()
        if rows:
            return str(rows[0])
    except Exception as e:
        print(f"Error getting business date: {e}")
        pass
    finally:
        cursor.close()
        conn.close()
    return datetime.now().strftime("%Y-%m-%d")

def get_saved_watermark(dw_config: dict, table_name: str) -> str:
    query = f"(SELECT last_value, last_business_date FROM etl_control.watermark WHERE table_name = '{table_name}') as wm LIMIT 1"

    import psycopg2
    
    db_info = get_db_info(dw_config)
    
    conn = psycopg2.connect(
        host=db_info["host"],
        port=db_info["port"],
        database=db_info["database"],
        user=db_info["user"],
        password=db_info["password"]
    )
    cursor = conn.cursor()

    try:
        cursor.execute(query)
        rows = cursor.fetchone()
        if rows:
            return str(rows[0])
    except Exception as e:
        print(f"Error getting watermark for table {table_name}: {e}")
        pass
    finally:
        cursor.close()
        conn.close()
    return "1970-01-01 00:00:00"

def upsert_watermark(dw_cfg: dict, table_name: str, mode: str, new_watermark_value: str, business_date: str, batch_id: str):
    """
    Ghi đè hoặc cập nhật mốc watermark mới nhất vào bảng etl_control.watermark trong DW.
    Sử dụng lệnh UPSERT (INSERT ... ON CONFLICT DO UPDATE).
    """
    import psycopg2
    
    db_info = get_db_info(dw_cfg)
    
    conn = psycopg2.connect(
        host=db_info["host"],
        port=db_info["port"],
        database=db_info["database"],
        user=db_info["user"],
        password=db_info["password"]
    )

    cursor = conn.cursor()
    
    try:
        upsert_query = """
            INSERT INTO etl_control.watermark (table_name, mode, last_value, last_business_date, last_batch_id, updated_at)
            VALUES (%s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
            ON CONFLICT (table_name) 
            DO UPDATE SET 
                last_value = EXCLUDED.last_value,
                last_business_date = EXCLUDED.last_business_date,
                last_batch_id = EXCLUDED.last_batch_id,
                updated_at = CURRENT_TIMESTAMP;
        """
        cursor.execute(upsert_query, (table_name, mode, new_watermark_value, business_date, batch_id))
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

    ingest_date = interval_end.strftime("%Y-%m-%d")
    ingest_hour = interval_end.strftime("%H")

    log_batch_status(dw_cfg, batch_id, table_name, "RAW", ingest_date, 0, "RUNNING")

    try:
        saved_wm_str = get_saved_watermark(dw_config, table_name)
        saved_wm_dt = datetime.fromisoformat(saved_wm_str)

        # Nếu lần đầu chạy (watermark = 1970), quét toàn bộ lịch sử backfill tới interval_end;
        # các lần sau lấy min(interval_start, saved_wm) trừ đi lookback_hours để bắt dữ liệu đến trễ.
        if saved_wm_dt.year <= 1970:
            lower_ts_str = "1970-01-01 00:00:00"

        else:
            effective_base_dt = min(interval_start, saved_wm_dt)
            lower_ts_str = (
                effective_base_dt - timedelta(hours=lookback_hours)
            ).strftime("%Y-%m-%d %H:%M:%S")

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
            upsert_watermark(
                dw_cfg=dw_cfg,
                table_name=table_name,
                mode="incremental",
                new_watermark_value=upper_ts_str,
                business_date=ingest_date,
                batch_id=batch_id,
            )
            log_batch_status(
                dw_cfg, batch_id, table_name, "RAW", ingest_date, 0, "SUCCESS"
            )
            return

        sub_query = f"""
        (
            SELECT
                *
            FROM public.{table_name}
            WHERE 
                {wm_col} >= '{lower_ts_str}'
                AND {wm_col} < '{upper_ts_str}'
        ) AS inc_{table_name}"""

        df_inc = spark.read.jdbc(
            url=oltp_cfg["url"],
            table=sub_query,
            properties={
                "fetchsize": "5000",
                **oltp_cfg["properties"],
            },
            lowerBound=min_id,
            upperBound=max(max_id, min_id + 1),
            numPartitions=8,
            column=part_col
        )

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
            mode="incremental",
            new_watermark_value=upper_ts_str,
            business_date=ingest_date,
            batch_id=batch_id,
        )

        log_batch_status(
            dw_cfg, batch_id, table_name, "RAW", ingest_date, row_cnt, "SUCCESS"
        )

        print(
            f"[INC EXTRACT] Saved {table_name} ({row_cnt} rows) -> "
            f"{hdfs_path}/ingest_date={ingest_date}/ingest_hour={ingest_hour}"
        )

    except Exception as exc:
        print(f"[ERROR] Failed to extract incremental data for {table_name}: {exc}")
        log_batch_status(dw_cfg, batch_id, table_name, "RAW", ingest_date, 0, "FAILED", str(exc))
        raise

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

    log_batch_status(dw_cfg, batch_id, table_name, "RAW", ingest_date, 0, "RUNNING")

    try:
        df_full = spark.read.jdbc(
            url=oltp_cfg["url"],
            table=f"public.{table_name}",
            properties=oltp_cfg["properties"]
        ).cache()

        try:
            row_cnt = df_full.count()

            df_enriched = (
                df_full
                .withColumn("_batch_id", F.lit(batch_id))
                .withColumn("_ingest_ts", F.current_timestamp())
                .withColumn("ingest_date", F.lit(ingest_date))
            )

            df_enriched.coalesce(1).write.mode("overwrite").partitionBy("ingest_date").parquet(hdfs_path)
        
        finally:
            df_full.unpersist()

        upsert_watermark(
            dw_cfg=dw_cfg,
            table_name=table_name,
            mode="full",
            new_watermark_value=ingest_date,
            business_date=ingest_date,
            batch_id=batch_id,
        )

        log_batch_status(
            dw_cfg, batch_id, table_name, "RAW", ingest_date, row_cnt, "SUCCESS"
        )

        print(
            f"[FULL EXTRACT] Saved {table_name} ({row_cnt} rows) -> "
            f"{hdfs_path}/ingest_date={ingest_date}"
        )

    except Exception as exc:
        print(f"[ERROR] Failed to extract full data for {table_name}: {exc}")
        log_batch_status(dw_cfg, batch_id, table_name, "RAW", ingest_date, 0, "FAILED", str(exc))
        raise
    

if __name__ == "__main__":
    config_path = sys.argv[1] if len(sys.argv) > 1 else "/opt/configs/tables.yml"
    now_dt = datetime.now()
    start_iso = sys.argv[2] if len(sys.argv) > 2 else (now_dt - timedelta(hours=1)).isoformat()
    end_iso = sys.argv[3] if len(sys.argv) > 3 else now_dt.isoformat()
    batch_id = sys.argv[4] if len(sys.argv) > 4 else f"batch_{now_dt.strftime('%Y%m%d_%H%M')}"

    interval_start = datetime.fromisoformat(start_iso.replace("Z", "")).replace(
        tzinfo=None
    )
    interval_end = datetime.fromisoformat(end_iso.replace("Z", "")).replace(
        tzinfo=None
    )

    spark = build_spark_session("Credit_Lakehouse_JDBC_Batch_Raw")

    try:
        cfg = load_tables_config(config_path)
        dw_cfg = get_dw_jdbc_config()
        oltp_cfg = get_oltp_jdbc_config()
        for table_name, table_meta in cfg["tables"].items():
            mode = table_meta.get("mode")
            if mode == "incremental":
                extract_incremental_table(
                    spark,
                    oltp_cfg,
                    dw_cfg,
                    table_name,
                    table_meta,
                    interval_start,
                    interval_end,
                    batch_id
                )
            elif mode == "full":
                extract_full_table(spark, table_name, oltp_cfg, dw_cfg, batch_id, interval_end)
    finally:
        spark.stop()
        
    