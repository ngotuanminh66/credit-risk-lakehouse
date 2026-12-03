"""
Quản lý kết nối PostgreSQL, giao dịch nguyên tử (atomic transaction),
khóa tư vấn độc quyền cho EOD (pg_advisory_lock) và kiểm tra dung lượng DB.
"""

from contextlib import contextmanager
import psycopg2
from simulator.config import settings

EOD_ADVISORY_LOCK_KEY = 20261106


def get_connection():
    """Tạo kết nối mới tới PostgreSQL OLTP (core_banking)."""
    return psycopg2.connect(
        host=settings.db_host,
        port=settings.db_port,
        dbname=settings.db_name,
        user=settings.db_user,
        password=settings.db_password,
    )


@contextmanager
def atomic_tx(conn):
    """
    Context manager đảm bảo 1 sự kiện nghiệp vụ = 1 giao dịch DB nguyên tử.
    Tự động COMMIT khi thành công và ROLLBACK khi có ngoại lệ.
    """
    try:
        with conn:
            with conn.cursor() as cur:
                yield cur
    except Exception:
        raise


@contextmanager
def exclusive_eod_lock(conn):
    """
    Khóa tư vấn cấp phiên (pg_advisory_lock) đảm bảo EOD/COB chạy độc quyền,
    không xung đột với các luồng giao dịch ban ngày.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s);", (EOD_ADVISORY_LOCK_KEY,))
    try:
        yield
    finally:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s);", (EOD_ADVISORY_LOCK_KEY,))
        conn.commit()


def get_db_size_bytes(conn) -> int:
    """Lấy tổng dung lượng hiện tại của database core_banking (bytes)."""
    with conn.cursor() as cur:
        cur.execute("SELECT pg_database_size(current_database());")
        return int(cur.fetchone()[0])

