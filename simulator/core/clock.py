"""
Quản lý Ngày hạch toán (current_business_date trong public.system_state)
và trọng số phân phối giao dịch theo giờ hành chính (Intraday Virtual Clock).
"""

from datetime import date, timedelta
from simulator.core.db import atomic_tx

# Trọng số giao dịch cho 24 giờ trong ngày (cao điểm giờ hành chính 08:00 - 17:00)
HOURLY_TRAFFIC_WEIGHTS = [
    0.005, 0.003, 0.002, 0.002, 0.003, 0.005,  # 00h - 05h: Rất thấp (batch/auto)
    0.015, 0.035, 0.085, 0.105, 0.110, 0.080,  # 06h - 11h: Cao điểm sáng
    0.045, 0.085, 0.110, 0.105, 0.085, 0.045,  # 12h - 17h: Nghỉ trưa & Cao điểm chiều
    0.025, 0.020, 0.015, 0.008, 0.004, 0.003,  # 18h - 23h: Giao dịch Mobile buổi tối
]


def get_current_business_date(conn) -> date:
    """Đọc ngày hạch toán hiện tại từ bảng singleton public.system_state."""
    with conn.cursor() as cur:
        cur.execute("SELECT current_business_date FROM public.system_state WHERE state_id = 1;")
        row = cur.fetchone()
        return row[0]


def set_business_date(conn, target_date: date, status: str = "OPEN") -> None:
    """Thiết lập lại ngày hạch toán trong public.system_state (dùng khi bắt đầu backfill)."""
    prev_date = target_date - timedelta(days=1)
    with atomic_tx(conn) as cur:
        cur.execute(
            """
            UPDATE public.system_state
            SET current_business_date = %s,
                previous_business_date = %s,
                system_status = %s,
                updated_at = CURRENT_TIMESTAMP
            WHERE state_id = 1;
            """,
            (target_date, prev_date, status),
        )


def add_months(d: date, months: int) -> date:
    """Cộng số tháng vào ngày d (giữ đúng ngày trong tháng hoặc ngày cuối tháng)."""
    month = d.month - 1 + months
    year = d.year + month // 12
    month = month % 12 + 1
    # Số ngày tối đa của tháng đích
    if month in (1, 3, 5, 7, 8, 10, 12):
        max_day = 31
    elif month in (4, 6, 9, 11):
        max_day = 30
    else:
        is_leap = year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)
        max_day = 29 if is_leap else 28
    return date(year, month, min(d.day, max_day))


def get_or_init_intraday_checkpoint(conn, current_b_date: date) -> tuple[int, bool]:
    """
    Đọc mốc giờ mô phỏng (next_sim_hour: 0..24) và cờ salaries_credited của ngày hiện tại.
    Nếu sang ngày mới hoặc bảng chưa có dòng, tự động khởi tạo về (0, False).
    """
    with atomic_tx(conn) as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS sim_internal.runtime_checkpoint (
                checkpoint_id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (checkpoint_id = 1),
                business_date DATE NOT NULL,
                next_sim_hour SMALLINT NOT NULL DEFAULT 0 CHECK (next_sim_hour BETWEEN 0 AND 24),
                salaries_credited BOOLEAN NOT NULL DEFAULT FALSE,
                updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        cur.execute(
            "SELECT business_date, next_sim_hour, salaries_credited FROM sim_internal.runtime_checkpoint WHERE checkpoint_id = 1;"
        )
        row = cur.fetchone()
        if not row or row[0] != current_b_date:
            cur.execute(
                """
                INSERT INTO sim_internal.runtime_checkpoint (
                    checkpoint_id, business_date, next_sim_hour, salaries_credited, updated_at
                )
                VALUES (1, %s, 0, FALSE, CURRENT_TIMESTAMP)
                ON CONFLICT (checkpoint_id) DO UPDATE SET
                    business_date = EXCLUDED.business_date,
                    next_sim_hour = 0,
                    salaries_credited = FALSE,
                    updated_at = CURRENT_TIMESTAMP;
                """,
                (current_b_date,),
            )
            return 0, False
        return int(row[1]), bool(row[2])


def save_intraday_checkpoint(
    conn,
    business_date: date,
    next_sim_hour: int,
    salaries_credited: bool = True,
) -> None:
    """Cập nhật mốc giờ mô phỏng đã hoàn thành để khi dừng/bật lại sẽ chạy tiếp đúng giờ đó."""
    with atomic_tx(conn) as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS sim_internal.runtime_checkpoint (
                checkpoint_id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (checkpoint_id = 1),
                business_date DATE NOT NULL,
                next_sim_hour SMALLINT NOT NULL DEFAULT 0 CHECK (next_sim_hour BETWEEN 0 AND 24),
                salaries_credited BOOLEAN NOT NULL DEFAULT FALSE,
                updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            INSERT INTO sim_internal.runtime_checkpoint (
                checkpoint_id, business_date, next_sim_hour, salaries_credited, updated_at
            )
            VALUES (1, %s, %s, %s, CURRENT_TIMESTAMP)
            ON CONFLICT (checkpoint_id) DO UPDATE SET
                business_date = EXCLUDED.business_date,
                next_sim_hour = EXCLUDED.next_sim_hour,
                salaries_credited = EXCLUDED.salaries_credited,
                updated_at = CURRENT_TIMESTAMP;
            """,
            (business_date, next_sim_hour, salaries_credited),
        )

