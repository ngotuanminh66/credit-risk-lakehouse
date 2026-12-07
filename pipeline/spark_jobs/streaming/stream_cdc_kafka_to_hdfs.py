from datetime import datetime
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, "/opt/spark_jobs")

from common.config_loader import get_dw_jdbc_config
from common.etl_logger import log_batch_status

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    current_timestamp,
    date_format,
    from_json,
    get_json_object,
    lit,
    when,
)
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import LongType, StringType, StructField, StructType

from common.config_loader import load_tables_config
from common.spark_session import build_spark_session


def start_cdc_table_stream(
    spark: SparkSession,
    kafka_bootstrap: str,
    table_name: str,
    table_meta: dict,
    batch_id: str,
    trigger_mode: str = "available_now",
) -> StreamingQuery:
    topic_name = table_meta["kafka_topic"]
    pk_col = table_meta["primary_key"][0]
    hdfs_output_path = f"hdfs://namenode:9000/datalake/raw/cdc/{table_name}"
    hdfs_checkpoint_path = (
        f"hdfs://namenode:9000/datalake/_checkpoints/cdc/{table_name}"
    )

    print(f"Starting CDC stream for table: {table_name}")
    print(f"Topic: {topic_name}")
    print(f"Primary Key: {pk_col}")
    print(f"HDFS Output Path: {hdfs_output_path}")
    print(f"HDFS Checkpoint Path: {hdfs_checkpoint_path}")

    # Dataframe to consume from kafka
    df_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)  # host:port kafka broker
        .option("subscribe", topic_name)
        .option("startingOffsets", "earliest")
        .option(
            "maxOffsetsPerTrigger", 20000
        )  # Maximum number of offsets to process per trigger
        .option(
            "failOnDataLoss", "false"
        )  # Skip the corrupted offsets and continue processing
        .load()
    )

    # Define source schema for Debezium (Metadata extracted from the Kafka message)
    source_schema = StructType(
        [
            StructField(
                "lsn", LongType(), True
            ),  # Log Sequence Number ~ unique offset number
            StructField("ts_ms", LongType(), True),  # Timestamp in milliseconds
            StructField("snapshot", StringType(), True),  # Snapshot mode
            StructField("table", StringType(), True),  # Table name
        ]
    )

    envelope_schema = StructType(
        [
            StructField(
                "payload",
                StructType(
                    [
                        StructField("op", StringType(), True),
                        StructField("ts_ms", LongType(), True),
                        StructField("source", source_schema, True),
                        StructField("before", StringType(), True),
                        StructField("after", StringType(), True),
                    ]
                ),
                True,
            ),
            StructField("op", StringType(), True),  # Operation type (c,u,d)
            StructField(
                "ts_ms", LongType(), True
            ),  # Capture timestamp from Debezium
            StructField(
                "source", source_schema, True
            ),  # Source metadata (lsn, ts_ms, snapshot, table)
            StructField(
                "before", StringType(), True
            ),  # Before image of the row (JSON)
            StructField(
                "after", StringType(), True
            ),  # After image of the row (JSON)
        ]
    )

    # Decode key-value from binary to string
    df_raw_str = df_kafka.selectExpr(
        "CAST(key AS STRING) AS kafka_key",
        "CAST(value AS STRING) AS kafka_value",
        "partition AS kafka_partition",
        "offset AS kafka_offset",
        "timestamp AS kafka_ts",
    )

    # Parse the JSON 'value' column into a structured format
    df_parsed = (
        df_raw_str.withColumn("env", from_json(col("kafka_value"), envelope_schema))
        .withColumn("op", coalesce(col("env.payload.op"), col("env.op")))
        .withColumn(
            "change_seq_lsn",
            coalesce(col("env.payload.source.lsn"), col("env.source.lsn")),
        )
        .withColumn(
            "source_ts_ms",
            coalesce(col("env.payload.source.ts_ms"), col("env.source.ts_ms")),
        )
        .withColumn(
            "before_json", coalesce(col("env.payload.before"), col("env.before"))
        )
        .withColumn("after_json", coalesce(col("env.payload.after"), col("env.after")))
        .filter(col("op").isNotNull())
        .withColumn(
            "active_json",
            when(col("op") == "d", col("before_json")).otherwise(col("after_json")),
        )
        .withColumn("pk_value", get_json_object(col("active_json"), f"$.{pk_col}"))
        .withColumn("entity", lit(table_name))
        .withColumn("_batch_id", lit(batch_id))
        .withColumn("_ingest_ts", current_timestamp())
        .withColumn("ingest_date", date_format(current_timestamp(), "yyyy-MM-dd"))
        .withColumn("ingest_hour", date_format(current_timestamp(), "HH"))
        .select(
            "entity",
            "pk_value",
            "op",
            "change_seq_lsn",
            "source_ts_ms",
            "before_json",
            "after_json",
            "kafka_partition",
            "kafka_offset",
            "_batch_id",
            "_ingest_ts",
            "ingest_date",
            "ingest_hour",
        )
    )

    writer = (
        df_parsed.writeStream.queryName(f"cdc_raw_{table_name}")
        .format("parquet")
        .outputMode("append")
        .option("path", hdfs_output_path)
        .option("checkpointLocation", hdfs_checkpoint_path)
        .partitionBy("ingest_date", "ingest_hour")
    )

    if trigger_mode == "continuous":
        return writer.trigger(processingTime="30 seconds").start()

    return writer.trigger(availableNow=True).start()

def _extract_processed_rows(query: StreamingQuery) -> int:
    """Tổng số bản ghi đã xử lý trong lần chạy availableNow từ recentProgress."""
    total = 0
    for prog in query.recentProgress or []:
        total += int(prog.get("numInputRows", 0))
    return total

if __name__ == "__main__":
    config_path = sys.argv[1] if len(sys.argv) > 1 else "/opt/configs/tables.yml"
    batch_id = sys.argv[2] if len(sys.argv) > 2 else "manual_cdc_batch"
    trigger_mode = sys.argv[3] if len(sys.argv) > 3 else "available_now"
    business_date = datetime.now().strftime("%Y-%m-%d")

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    print(f"Kafka Brokers: {kafka_bootstrap}")

    spark = build_spark_session("Credit_Lakehouse_CDC_Streaming_Raw")
    tables_config = load_tables_config(config_path)
    dw_cfg = get_dw_jdbc_config()

    cdc_tables = {}

    for key, value in tables_config["tables"].items():
        if value.get("mode") == "cdc":
            cdc_tables[key] = value

    print(f"CDC Tables: {cdc_tables}")

    queries = []
    for table_name, table_meta in cdc_tables.items():
        try:
            print(f"Starting CDC stream for table: {table_name}")
            q = start_cdc_table_stream(
                spark,
                kafka_bootstrap,
                table_name,
                table_meta,
                batch_id,
                trigger_mode,
            )

            if trigger_mode == "continuous":
                queries.append(q)
            else:
                q.awaitTermination()
                rows = _extract_processed_rows(q)
                log_batch_status(
                    dw_cfg,
                    batch_id,
                    table_name,
                    "RAW",
                    business_date,
                    rows,
                    "SUCCESS",
                )

            if trigger_mode == "continuous":
                for q in queries:
                    print(f"Waiting for query {q.name} to complete")
                    q.awaitTermination()
        except Exception as exc:
            log_batch_status(
                dw_cfg,
                batch_id,
                table_name,
                "RAW",
                business_date,
                0,
                "FAILED",
                str(exc),
            )
            raise
    print("All CDC streams completed successfully")
    spark.stop()
