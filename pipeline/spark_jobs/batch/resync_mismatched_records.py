# FILE: pipeline/spark_jobs/batch/resync_mismatched_records.py
from __future__ import annotations

from datetime import date, datetime
import hashlib
import os
import sys
from urllib.parse import urlparse

sys.path.insert(0, "/opt/spark_jobs")

import psycopg2
from psycopg2.extras import RealDictCursor, execute_values

from common.config_loader import (
    get_dw_jdbc_config,
    get_oltp_jdbc_config,
    load_tables_config,
)
from common.etl_logger import log_batch_status

DEFAULT_SALT = os.getenv("PII_HASH_SALT", "BankCreditRiskLakehouseSalt2026")
CHUNK_SIZE = 500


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


def _sha256_salted(val, salt: str) -> str | None:
    if val is None:
        return None
    val_str = val.isoformat() if isinstance(val, date) and not isinstance(val, datetime) else str(val)
    return hashlib.sha256(f"{val_str}{salt}".encode("utf-8")).hexdigest()


def _fetch_pii_map(oltp_conn) -> dict[str, list[str]]:
    pii_map: dict[str, list[str]] = {}
    with oltp_conn.cursor() as cur:
        cur.execute(
            "SELECT table_name, column_name FROM public.v_pii_catalog WHERE pii_tag = 'PII:high';"
        )
        for tbl, col in cur.fetchall():
            pii_map.setdefault(tbl, []).append(col)
    return pii_map


def _fetch_pending_queue(dw_conn) -> dict[str, list[str]]:
    pending: dict[str, list[str]] = {}
    with dw_conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_name, pk_value
            FROM etl_control.resync_queue
            WHERE status = 'PENDING'
            ORDER BY table_name, queue_id;
            """
        )
        for tbl, pk_val in cur.fetchall():
            pending.setdefault(tbl, []).append(str(pk_val))
    return pending


def _get_table_column_types(conn, schema_name: str, table_name: str) -> dict[str, str]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position;
            """,
            (schema_name, table_name),
        )
        return {r[0]: r[1] for r in cur.fetchall()}


def _pg_array_cast(data_type: str) -> str:
    dt = data_type.lower()
    if "bigint" in dt:
        return "bigint[]"
    if "smallint" in dt:
        return "smallint[]"
    if "integer" in dt:
        return "integer[]"
    return "text[]"


def _cast_pk_values(pk_values: list[str], data_type: str) -> list:
    dt = data_type.lower()
    if any(t in dt for t in ("bigint", "integer", "smallint")):
        return [int(v) for v in pk_values]
    return pk_values


def _upsert_rows(
    cur,
    schema_name: str,
    table_name: str,
    pk_col: str,
    cols: list[str],
    rows: list[tuple],
) -> None:
    if not rows:
        return
    full_table = f"{schema_name}.{table_name}"
    idx_name = f"uq_{table_name}_{pk_col}"
    cur.execute(
        f'CREATE UNIQUE INDEX IF NOT EXISTS "{idx_name}" ON {full_table} ("{pk_col}");'
    )

    col_sql = ", ".join(f'"{c}"' for c in cols)
    non_pk_cols = [c for c in cols if c != pk_col]
    if non_pk_cols:
        update_sql = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in non_pk_cols)
        conflict_sql = f'ON CONFLICT ("{pk_col}") DO UPDATE SET {update_sql}'
    else:
        conflict_sql = f'ON CONFLICT ("{pk_col}") DO NOTHING'

    execute_values(
        cur,
        f"INSERT INTO {full_table} ({col_sql}) VALUES %s {conflict_sql};",
        rows,
    )


def resync_table(
    oltp_conn,
    dw_conn,
    dw_cfg: dict,
    table_name: str,
    table_meta: dict,
    pk_values: list[str],
    pii_cols: list[str],
    batch_id: str,
    process_date: str,
    salt: str,
) -> int:
    pk_col = table_meta["primary_key"][0]
    stg_table = f"src_{table_name}"
    vault_table = f"vault_{table_name}"

    oltp_col_types = _get_table_column_types(oltp_conn, "public", table_name)
    stg_col_types = _get_table_column_types(dw_conn, "staging", stg_table)
    vault_col_types = _get_table_column_types(dw_conn, "pii_vault", vault_table)

    if not stg_col_types:
        print(f"[RESYNC SKIP] Bảng staging.{stg_table} chưa tồn tại.")
        return 0

    log_batch_status(dw_cfg, batch_id, table_name, "STAGING", process_date, 0, "RUNNING")

    pk_type = oltp_col_types[pk_col]
    arr_cast = _pg_array_cast(pk_type)
    stg_common_cols = [c for c in oltp_col_types if c in stg_col_types]
    pii_set = set(pii_cols)

    # Cột ghi thêm cho metadata Staging nếu bảng có sẵn
    stg_write_cols = list(stg_common_cols)
    for meta_col in ("is_deleted", "_batch_id", "_ingest_ts", "process_date"):
        if meta_col in stg_col_types and meta_col not in stg_write_cols:
            stg_write_cols.append(meta_col)

    vault_common_cols = [c for c in oltp_col_types if c in vault_col_types]
    vault_write_cols = list(vault_common_cols)
    for meta_col in ("pk_value", "_batch_id", "_ingest_ts", "process_date"):
        if meta_col in vault_col_types and meta_col not in vault_write_cols:
            vault_write_cols.append(meta_col)

    total_resolved = 0
    now_ts = datetime.now()

    try:
        for i in range(0, len(pk_values), CHUNK_SIZE):
            chunk_pks_str = pk_values[i : i + CHUNK_SIZE]
            chunk_pks_typed = _cast_pk_values(chunk_pks_str, pk_type)

            # 1. Đọc bản ghi nguồn mới nhất từ core_banking theo đúng PK Index
            select_sql = ", ".join(f'"{c}"' for c in oltp_col_types)
            with oltp_conn.cursor(cursor_factory=RealDictCursor) as o_cur:
                o_cur.execute(
                    f'SELECT {select_sql} FROM public.{table_name} '
                    f'WHERE "{pk_col}" = ANY(%s::{arr_cast});',
                    (chunk_pks_typed,),
                )
                src_rows = o_cur.fetchall()

            found_by_pk = {str(r[pk_col]): r for r in src_rows}
            missing_pks_str = [pk for pk in chunk_pks_str if pk not in found_by_pk]

            # Chuẩn bị bản ghi cho pii_vault (plaintext) và staging (hashed PII)
            vault_tuples: list[tuple] = []
            stg_tuples: list[tuple] = []

            for pk_str, row_dict in found_by_pk.items():
                if vault_col_types and pii_set:
                    v_row = []
                    for c in vault_write_cols:
                        if c in row_dict:
                            v_row.append(row_dict[c])
                        elif c == "pk_value":
                            v_row.append(pk_str)
                        elif c == "_batch_id":
                            v_row.append(batch_id)
                        elif c == "_ingest_ts":
                            v_row.append(now_ts)
                        elif c == "process_date":
                            v_row.append(process_date)
                    vault_tuples.append(tuple(v_row))

                s_row = []
                for c in stg_write_cols:
                    if c in row_dict:
                        val = row_dict[c]
                        if c in pii_set:
                            val = _sha256_salted(val, salt)
                        s_row.append(val)
                    elif c == "is_deleted":
                        s_row.append(False)
                    elif c == "_batch_id":
                        s_row.append(batch_id)
                    elif c == "_ingest_ts":
                        s_row.append(now_ts)
                    elif c == "process_date":
                        s_row.append(process_date)
                stg_tuples.append(tuple(s_row))

            # 2. Thực thi cập nhật nguyên tử vào pii_vault, staging và etl_control.resync_queue
            with dw_conn.cursor() as d_cur:
                # 2a. Ghi pii_vault trước (bảo toàn dữ liệu nhạy cảm gốc)
                if vault_tuples:
                    _upsert_rows(
                        d_cur, "pii_vault", vault_table, pk_col, vault_write_cols, vault_tuples
                    )

                # 2b. Upsert bản ghi đã băm PII vào staging.src_*
                if stg_tuples:
                    _upsert_rows(
                        d_cur, "staging", stg_table, pk_col, stg_write_cols, stg_tuples
                    )

                # 2c. Xử lý các khóa đã bị xóa cứng ở OLTP (GDPR delete)
                if missing_pks_str:
                    missing_typed = _cast_pk_values(missing_pks_str, stg_col_types[pk_col])
                    stg_arr_cast = _pg_array_cast(stg_col_types[pk_col])
                    if "is_deleted" in stg_col_types:
                        d_cur.execute(
                            f'UPDATE staging.{stg_table} '
                            f'SET is_deleted = TRUE '
                            f'WHERE "{pk_col}" = ANY(%s::{stg_arr_cast});',
                            (missing_typed,),
                        )
                    else:
                        d_cur.execute(
                            f'DELETE FROM staging.{stg_table} '
                            f'WHERE "{pk_col}" = ANY(%s::{stg_arr_cast});',
                            (missing_typed,),
                        )

                    if vault_col_types:
                        v_arr_cast = _pg_array_cast(vault_col_types[pk_col])
                        v_typed = _cast_pk_values(missing_pks_str, vault_col_types[pk_col])
                        d_cur.execute(
                            f'DELETE FROM pii_vault.{vault_table} '
                            f'WHERE "{pk_col}" = ANY(%s::{v_arr_cast});',
                            (v_typed,),
                        )

                # 2d. Chuyển trạng thái PENDING -> RESYNCED (xóa bản ghi RESYNCED cũ nếu trùng PK)
                d_cur.execute(
                    """
                    DELETE FROM etl_control.resync_queue
                    WHERE table_name = %s
                      AND pk_value = ANY(%s::text[])
                      AND status = 'RESYNCED';
                    """,
                    (table_name, chunk_pks_str),
                )
                d_cur.execute(
                    """
                    UPDATE etl_control.resync_queue
                    SET status = 'RESYNCED',
                        resolved_at = CURRENT_TIMESTAMP
                    WHERE table_name = %s
                      AND pk_value = ANY(%s::text[])
                      AND status = 'PENDING';
                    """,
                    (table_name, chunk_pks_str),
                )

            dw_conn.commit()
            total_resolved += len(chunk_pks_str)

        log_batch_status(
            dw_cfg, batch_id, table_name, "STAGING", process_date, total_resolved, "SUCCESS"
        )
        print(
            f"[SELF-HEAL] {table_name:<22} | Đã đồng bộ bù {total_resolved} bản ghi -> RESYNCED"
        )
        return total_resolved
    except Exception as exc:
        dw_conn.rollback()
        log_batch_status(
            dw_cfg, batch_id, table_name, "STAGING", process_date, 0, "FAILED", str(exc)
        )
        raise


if __name__ == "__main__":
    config_path = sys.argv[1] if len(sys.argv) > 1 else "/opt/configs/tables.yml"
    batch_id = (
        sys.argv[2]
        if len(sys.argv) > 2
        else f"resync_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    )
    process_date = datetime.now().strftime("%Y-%m-%d")

    cfg = load_tables_config(config_path)
    oltp_cfg = get_oltp_jdbc_config()
    dw_cfg = get_dw_jdbc_config()

    oltp_conn = _get_pg_conn(oltp_cfg)
    dw_conn = _get_pg_conn(dw_cfg)
    try:
        pending_by_table = _fetch_pending_queue(dw_conn)
        if not pending_by_table:
            print("[SELF-HEAL] Hàng đợi etl_control.resync_queue trống (0 bản ghi PENDING).")
            sys.exit(0)

        pii_map = _fetch_pii_map(oltp_conn)
        tables_cfg = cfg.get("tables", {})
        grand_total = 0

        for tbl_name, pks in pending_by_table.items():
            tbl_meta = tables_cfg.get(tbl_name)
            if not tbl_meta:
                print(f"[SELF-HEAL WARN] Không tìm thấy cấu hình cho bảng '{tbl_name}' trong tables.yml.")
                continue
            grand_total += resync_table(
                oltp_conn=oltp_conn,
                dw_conn=dw_conn,
                dw_cfg=dw_cfg,
                table_name=tbl_name,
                table_meta=tbl_meta,
                pk_values=pks,
                pii_cols=pii_map.get(tbl_name, []),
                batch_id=batch_id,
                process_date=process_date,
                salt=DEFAULT_SALT,
            )

        print(f"[SELF-HEAL DONE] Tổng số bản ghi đã tự phục hồi: {grand_total}")
    finally:
        oltp_conn.close()
        dw_conn.close()