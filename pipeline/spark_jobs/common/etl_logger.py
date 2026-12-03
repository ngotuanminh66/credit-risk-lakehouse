import psycopg2
from urllib.parse import urlparse

def log_batch_status(
    dw_jdbc_config: dict,
    batch_id: str,
    table_name: str,
    layer: str,
    business_date: str,
    rows: int,
    status: str,
    error_msg: str = ""
    ):
    dw_jdbc_url = dw_jdbc_config["url"]
    dw_properties = dw_jdbc_config["properties"]

    clean_url = dw_jdbc_url.replace("jdbc:", "")

    url_parts = urlparse(clean_url)
    host = url_parts.hostname
    port = url_parts.port
    database = url_parts.path.strip("/")
    username = dw_properties["user"]
    password = dw_properties["password"]

    conn = None
    try:
        conn = psycopg2.connect(
            host=host,
            port=port,
            user=username,
            password=password,
            dbname=database
        )
        cursor = conn.cursor()
        try:
            query = """
            INSERT INTO etl_control.batch_run_log (
                batch_id,
                table_name,
                layer,
                business_date,
                rows_processed,
                status,
                error_message,
                started_at,
                finished_at
            ) 
            VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP, CASE WHEN %s IN ('SUCCESS', 'FAILED') THEN CURRENT_TIMESTAMP ELSE NULL END)
            ON CONFLICT (batch_id, table_name, layer)
            DO UPDATE SET
                status = EXCLUDED.status,
                error_message = EXCLUDED.error_message,
                finished_at = EXCLUDED.finished_at,
                rows_processed = EXCLUDED.rows_processed
            """
            cursor.execute(query, (batch_id, table_name, layer, business_date, rows, status, error_msg, status))
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()
    except Exception as e:
        raise