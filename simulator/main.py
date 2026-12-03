"""
Entrypoint điều khiển Core Banking OLTP Traffic Simulator (17 bảng):
Hỗ trợ các chế độ CLI:
  1. python simulator/main.py backfill --months 12
     -> Chạy hết tốc lực (không sleep) khởi tạo ~5.000 khách hàng ban đầu + 12 tháng lịch sử
        giao dịch, trả nợ, quá hạn đủ 5 nhóm nợ (1-5), thu hồi nợ, tất toán sớm, bút toán đảo.
  2. python simulator/main.py run
     -> Chạy liên tục theo đồng hồ nén 60x (1 phút thực = 1 giờ mô phỏng -> 24 phút thực = 1 ngày nghiệp vụ)
        kèm Token Bucket giới hạn dung lượng (mặc định 10MB/ngày nghiệp vụ, tối đa 5GB).
  3. python simulator/main.py check
     -> Kiểm tra độc lập 7 bất biến sổ cái & thống kê số dòng 17 bảng OLTP.
  4. python simulator/main.py eod-once
     -> Chạy độc quyền 1 kỳ khóa sổ cuối ngày (EOD/COB).
"""

import argparse
import os
import random
import sys
import time
from datetime import date, timedelta

# Đảm bảo import được package simulator dù chạy từ thư mục gốc hay thư mục simulator/
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from simulator.config import settings
from simulator.core.clock import (
    HOURLY_TRAFFIC_WEIGHTS,
    get_current_business_date,
    get_or_init_intraday_checkpoint,
    save_intraday_checkpoint,
    set_business_date,
)
from simulator.core.db import get_connection, get_db_size_bytes
from simulator.core.token_bucket import TokenBucket
from simulator.generators.customer_generator import create_customers_batch
from simulator.generators.loan_generator import process_single_loan_application
from simulator.generators.risk_generator import run_daily_risk_and_eod
from simulator.generators.transaction_generator import (
    credit_monthly_salaries,
    generate_intraday_casa_deposits_batch,
    process_daily_repayments_and_events,
)
from simulator.scripts.seed_reference_data import (
    ensure_reference_data_seeded,
    main as seed_reference_main,
)
from simulator.services.invariant_service import check_all_invariants

ALL_17_TABLES = [
    "provinces",
    "debt_group_rules",
    "branches",
    "loan_products",
    "staff",
    "customers",
    "customer_addresses",
    "customer_employment",
    "credit_assessments",
    "accounts",
    "loan_applications",
    "loan_contracts",
    "account_transactions",
    "loan_schedules",
    "loan_repayments",
    "collaterals",
    "collection_cases",
]


def print_database_summary(conn) -> None:
    """In bảng tổng hợp số bản ghi của 17 bảng OLTP, phân bổ 5 nhóm nợ và kết quả 7 bất biến."""
    print("\n" + "=" * 78)
    print(" BÁO CÁO TRẠNG THÁI CORE BANKING OLTP (17 BẢNG) & KIỂM CHỨNG BẤT BIẾN")
    print("=" * 78)

    with conn.cursor() as cur:
        cur.execute("SELECT current_business_date, cob_sequence_no FROM public.system_state WHERE state_id = 1;")
        b_date, cob_seq = cur.fetchone()
        db_mb = get_db_size_bytes(conn) / (1024 * 1024)
        print(f" Ngày hạch toán hiện tại (current_business_date): {b_date} | COB Seq: {cob_seq} | DB Size: {db_mb:.2f} MB")
        print("-" * 78)

        for idx, tbl in enumerate(ALL_17_TABLES, start=1):
            cur.execute(f"SELECT COUNT(*) FROM public.{tbl};")
            row = cur.fetchone()
            cnt = int(row[0]) if row and row[0] is not None else 0
            print(f" {idx:02d}. public.{tbl:<24} : {cnt:>10,d} dòng")

        print("-" * 78)
        print(" PHÂN BỔ HỢP ĐỒNG TÍN DỤNG ĐANG HOẠT ĐỘNG THEO NHÓM NỢ (1 - 5):")
        cur.execute(
            """
            SELECT
                dgr.group_code,
                dgr.group_name,
                COUNT(lc.loan_id) AS contract_count,
                COALESCE(SUM(lc.outstanding_principal), 0) AS total_outstanding
            FROM public.debt_group_rules dgr
            LEFT JOIN public.loan_contracts lc
              ON lc.debt_group = dgr.group_code
             AND lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
            GROUP BY dgr.group_code, dgr.group_name
            ORDER BY dgr.group_code;
            """
        )
        rows = cur.fetchall()
        total_active = sum(int(r[2]) for r in rows)
        overdue_contracts = 0
        for g_code, g_name, cnt, out_sum in rows:
            pct = (int(cnt) / total_active * 100.0) if total_active > 0 else 0.0
            print(f"   - Nhóm {g_code} ({g_name:<32}): {int(cnt):>6,d} HĐ ({pct:>5.2f}%) | Dư nợ: {int(out_sum):>16,d} VND")

        cur.execute(
            """
            SELECT
                COUNT(*) FILTER (WHERE days_past_due > 0) AS overdue_cnt,
                COUNT(*) AS active_cnt
            FROM public.loan_contracts
            WHERE status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED');
            """
        )
        ovd_cnt, act_cnt = cur.fetchone()
        ovd_ratio = (int(ovd_cnt) / int(act_cnt) * 100.0) if int(act_cnt) > 0 else 0.0
        print(f"   => Tỷ lệ hợp đồng quá hạn (DPD >= 1): {ovd_cnt}/{act_cnt} ({ovd_ratio:.2f}%)")

    print("-" * 78)
    print(" KẾT QUẢ KIỂM TRA 7 BẤT BIẾN (INVARIANTS):")
    violations = check_all_invariants(conn, strict=False)
    for v in violations:
        status_str = "PASS (0 lỗi)" if v.violation_count == 0 else f"FAIL ({v.violation_count} lỗi)"
        print(f"   [{status_str}] {v.code}: {v.description}")
    print("=" * 78 + "\n")


def select_random_customers_for_loans(conn, count: int, rng: random.Random) -> list[int]:
    """Chọn ngẫu nhiên danh sách khách hàng đủ điều kiện cơ bản (KYC VERIFIED & có tài khoản ACTIVE) để nộp hồ sơ vay."""
    if count <= 0:
        return []
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.customer_id
            FROM public.customers c
            JOIN public.accounts a ON a.customer_id = c.customer_id
            WHERE c.kyc_status = 'VERIFIED'
              AND a.status = 'ACTIVE';
            """
        )
        all_ids = [int(r[0]) for r in cur.fetchall()]
    if not all_ids:
        return []
    return [rng.choice(all_ids) for _ in range(count)]


def run_backfill(
    months: int,
    initial_customers: int,
    daily_new_customers: int,
    daily_loans: int,
    seed: int,
) -> None:
    """
    Chạy chế độ Backfill tốc độ cao (không sleep):
    - Khởi tạo danh mục tham chiếu (nếu chưa có).
    - Đặt ngày bắt đầu sao cho sau `months` tháng + giai đoạn khởi động đầu kỳ (36 ngày),
      ngày nghiệp vụ kết thúc đúng vào 2026-01-01 và có đủ các khoản vay quá hạn > 360 ngày (Nhóm nợ 5).
    """
    seed_reference_main()
    rng = random.Random(seed)
    conn = get_connection()

    try:
        total_days = int(months * 30.5) + 36  # ~402 ngày cho 12 tháng để kỳ 1 quá hạn kịp chạm DPD > 360 (Nhóm 5)
        target_end_date = date(2026, 1, 1)
        start_date = target_end_date - timedelta(days=total_days)

        print(f"[BACKFILL] Thiết lập ngày bắt đầu hạch toán: {start_date} -> đích: {target_end_date} ({total_days} ngày nghiệp vụ)")
        set_business_date(conn, start_date, "OPEN")

        t0 = time.monotonic()

        # 1. Tạo tập khách hàng ban đầu (~5.000 khách hàng) theo từng lô 1.000 khách
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM public.customers;")
            row = cur.fetchone()
            existing_cust_count = int(row[0]) if row and row[0] is not None else 0

        to_create_initial = max(0, initial_customers - existing_cust_count)
        if to_create_initial > 0:
            print(f"[BACKFILL] Đang khởi tạo {to_create_initial:,d} khách hàng ban đầu...")
            batch_size = 1000
            remaining = to_create_initial
            while remaining > 0:
                chunk = min(batch_size, remaining)
                create_customers_batch(conn, chunk, start_date, rng)
                remaining -= chunk
            print(f"[BACKFILL] Đã tạo xong {to_create_initial:,d} khách hàng ban đầu ({time.monotonic() - t0:.1f}s).")

        # 2. Tạo đợt hồ sơ vay khởi đầu vào tuần đầu tiên (bao gồm cả nhóm khách DEFAULTER để nuôi nợ nhóm 5)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT customer_id
                FROM sim_internal.customer_behavior
                WHERE behavior_profile IN ('DEFAULTER', 'STRUGGLING')
                ORDER BY customer_id
                LIMIT 120;
                """
            )
            risk_seed_cids = [int(r[0]) for r in cur.fetchall()]

        initial_loan_cids = risk_seed_cids + select_random_customers_for_loans(conn, 280, rng)
        rng.shuffle(initial_loan_cids)
        for cid in initial_loan_cids:
            process_single_loan_application(conn, cid, start_date, rng)

        # 3. Vòng lặp qua từng ngày nghiệp vụ
        for day_idx in range(1, total_days + 1):
            b_date = get_current_business_date(conn)

            # 3a. Sinh khách hàng mới mỗi ngày
            if daily_new_customers > 0:
                n_new = max(1, int(rng.gauss(daily_new_customers, 3)))
                create_customers_batch(conn, n_new, b_date, rng)

            # 3b. Chi trả lương hàng tháng vào tài khoản CASA
            credit_monthly_salaries(conn, b_date)

            # 3c. Xử lý hồ sơ đăng ký vay mới trong ngày
            if daily_loans > 0:
                n_loans = max(1, int(rng.gauss(daily_loans, 4)))
                applicant_cids = select_random_customers_for_loans(conn, n_loans, rng)
                for cid in applicant_cids:
                    process_single_loan_application(conn, cid, b_date, rng)

            # 3d. Xử lý trả nợ đúng hạn, trả nợ trễ hạn, tất toán sớm và bút toán đảo
            process_daily_repayments_and_events(conn, b_date, rng)

            # 3e. Khóa sổ cuối ngày EOD & Kiểm tra 7 bất biến
            # Để tối ưu tốc độ backfill, kiểm tra full 7 bất biến mỗi 15 ngày và vào ngày cuối cùng
            should_check_strict = (day_idx % 15 == 0) or (day_idx == total_days)
            next_b_date = run_daily_risk_and_eod(
                conn,
                b_date,
                rng,
                strict_invariants=should_check_strict,
            )

            if day_idx % 30 == 0 or day_idx == total_days:
                elapsed = time.monotonic() - t0
                db_mb = get_db_size_bytes(conn) / (1024 * 1024)
                print(
                    f"[BACKFILL] Ngày {day_idx:03d}/{total_days} | Business Date: {b_date} -> {next_b_date} "
                    f"| Elapsed: {elapsed:5.1f}s | DB Size: {db_mb:6.1f} MB"
                )

        # Sinh ngay lô giao dịch mở cửa ngày mới (current_business_date) để mọi truy vấn lọc
        # WHERE business_date = current_business_date (như Case 16 Reversal) luôn có dữ liệu ngay lập tức
        final_b_date = get_current_business_date(conn)
        credit_monthly_salaries(conn, final_b_date)
        process_daily_repayments_and_events(conn, final_b_date, rng)

        # Kiểm tra 7 bất biến toàn diện lần cuối và in báo cáo
        check_all_invariants(conn, strict=True)
        print_database_summary(conn)

    finally:
        conn.close()


def run_realtime_compressed(seed: int, target_mb_per_day: float = settings.target_mb_per_business_day) -> None:
    """
    Chế độ `run`:
    - Chỉ nạp dữ liệu tham chiếu nếu bảng còn trống (không ghi đè lại mỗi lần bật `run`).
    - Nén thời gian 60x: 1 phút thực tế = 1 giờ mô phỏng (24 phút thực tế = 1 ngày nghiệp vụ).
    - Sinh lưu lượng theo đúng mục tiêu `target_mb_per_day` (mặc định 10 MB / ngày nghiệp vụ)
      phân bổ theo trọng số 24 giờ hành chính `HOURLY_TRAFFIC_WEIGHTS`.
    - Tự động đọc `current_business_date` từ `public.system_state` và `next_sim_hour` từ
      `sim_internal.runtime_checkpoint` để khi dừng (Ctrl+C) và chạy lại sẽ tiếp tục
      chính xác từ ngày + giờ mô phỏng đang dở dang mà không sinh trùng giao dịch (idempotent).
    """
    ensure_reference_data_seeded()
    conn = get_connection()
    bucket = TokenBucket(
        target_mb_per_sim_day=target_mb_per_day,
        sim_day_real_seconds=settings.sim_day_real_seconds,
    )
    real_seconds_per_sim_hour = settings.sim_day_real_seconds / 24.0
    target_bytes_per_day = int(target_mb_per_day * 1024 * 1024)

    print(
        f"[RUN] Khởi chạy Simulator chế độ Streaming nén {settings.time_compression:.0f}x "
        f"| Mục tiêu: ~{target_mb_per_day:.1f} MB / ngày nghiệp vụ "
        f"(1 giờ mô phỏng = {real_seconds_per_sim_hour:.1f}s thực tế, "
        f"1 ngày nghiệp vụ = {settings.sim_day_real_seconds / 60.0:.1f} phút thực tế)."
    )

    try:
        while True:
            day_start_bytes = get_db_size_bytes(conn)
            db_gb = day_start_bytes / (1024 ** 3)
            if db_gb >= settings.max_total_db_gb:
                print(
                    f"[SAFETY-STOP] Dung lượng DB ({db_gb:.2f} GB) đã chạm ngưỡng tối đa "
                    f"MAX_TOTAL_DB_GB={settings.max_total_db_gb:.2f} GB. Tạm dừng sinh dữ liệu!"
                )
                time.sleep(30)
                continue

            b_date = get_current_business_date(conn)
            start_hour, salaries_credited = get_or_init_intraday_checkpoint(conn, b_date)

            if start_hour > 0:
                print(
                    f"\n[RESUME] === Tiếp tục Ngày nghiệp vụ {b_date} từ Giờ mô phỏng {start_hour:02d}:00 "
                    f"(DB: {day_start_bytes / (1024 * 1024):.2f} MB) ==="
                )
            else:
                print(
                    f"\n[RUN] === Bắt đầu Ngày nghiệp vụ {b_date} "
                    f"(DB: {day_start_bytes / (1024 * 1024):.2f} MB | Target: +{target_mb_per_day:.1f} MB) ==="
                )

            # Đầu ngày ghi Có lương hàng tháng (chỉ chạy nếu chưa chạy trong ngày hôm nay + idempotent SQL)
            if not salaries_credited:
                credit_monthly_salaries(conn, b_date)
                save_intraday_checkpoint(conn, b_date, start_hour, salaries_credited=True)

            # Đi qua các giờ mô phỏng còn lại trong ngày (start_hour -> 23)
            for sim_hour in range(start_hour, 24):
                hour_start = time.monotonic()
                hour_db_start = get_db_size_bytes(conn)
                hour_rng = random.Random(f"{seed}-{b_date.isoformat()}-{sim_hour}")
                weight = HOURLY_TRAFFIC_WEIGHTS[sim_hour]
                hour_target_bytes = int(target_bytes_per_day * weight)

                # Đầu ngày (00h) và các giờ cao điểm (09h, 15h) thực thi batch trích thu nợ, tất toán sớm & bút toán đảo
                rep_summary = ""
                if sim_hour in (0, 9, 15):
                    rep_stats = process_daily_repayments_and_events(conn, b_date, hour_rng)
                    rep_summary = (
                        f" | Thu nợ: đúng hạn={rep_stats['on_time_paid']}, "
                        f"trả bù={rep_stats['delayed_paid']}, tất toán={rep_stats['early_settled']}, "
                        f"đảo={rep_stats['reversed']}"
                    )

                # Tính toán quy mô sinh dữ liệu trong giờ này để đạt đúng hour_target_bytes
                # Định mức thực tế trong PostgreSQL (kèm Index):
                # - 1 khách hàng mới (6 bảng): ~1,650 bytes
                # - 1 hồ sơ vay (kèm hợp đồng + ~24 kỳ lịch trả nợ + TSĐB): ~6,200 bytes
                # - 1 giao dịch CASA (account_transactions): ~290 bytes
                scale_factor = max(0.1, target_mb_per_day / max(0.1, settings.target_mb_per_business_day))
                target_cust_hour = max(1, int(round(settings.daily_new_customers * weight * scale_factor)))
                target_loans_hour = max(1, int(round(settings.daily_loan_applications * weight * scale_factor)))

                total_cust_created = 0
                total_loans_processed = 0
                total_casa_txns = 0
                estimated_bytes = 0

                # Chia thành các micro-batch rải đều trong giờ mô phỏng
                while True:
                    actual_delta = max(0, get_db_size_bytes(conn) - hour_db_start)
                    effective_bytes = max(actual_delta, estimated_bytes)
                    if effective_bytes >= hour_target_bytes:
                        break

                    # 1. Sinh khách hàng mới (nếu chưa đủ quota giờ)
                    if total_cust_created < target_cust_hour:
                        n_c = min(15, target_cust_hour - total_cust_created)
                        create_customers_batch(conn, n_c, b_date, hour_rng)
                        total_cust_created += n_c
                        estimated_bytes += n_c * 1650

                    # 2. Sinh hồ sơ vay & giải ngân (nếu chưa đủ quota giờ)
                    if total_loans_processed < target_loans_hour:
                        n_l = min(10, target_loans_hour - total_loans_processed)
                        cids = select_random_customers_for_loans(conn, n_l, hour_rng)
                        for cid in cids:
                            _, lid, _ = process_single_loan_application(conn, cid, b_date, hour_rng)
                            total_loans_processed += 1
                            estimated_bytes += 6800 if lid is not None else 450

                    # 3. Sinh giao dịch CASA nạp tiền / chuyển khoản NAPAS 247 lấp đầy dung lượng mục tiêu của giờ
                    rem_bytes = max(0, hour_target_bytes - max(get_db_size_bytes(conn) - hour_db_start, estimated_bytes))
                    if rem_bytes > 0:
                        n_txns = min(250, max(20, int(rem_bytes // 290) + 1))
                        inserted_txns = generate_intraday_casa_deposits_batch(conn, n_txns, b_date, hour_rng)
                        total_casa_txns += inserted_txns
                        estimated_bytes += inserted_txns * 290

                    wait_s = bucket.consume(32768)
                    if wait_s > 0:
                        elapsed_now = time.monotonic() - hour_start
                        if elapsed_now < real_seconds_per_sim_hour * 0.85:
                            time.sleep(min(wait_s, 1.0))

                # Lưu checkpoint giờ đã hoàn tất để nếu người dùng nhấn Ctrl+C sẽ nối tiếp từ sim_hour + 1
                save_intraday_checkpoint(conn, b_date, sim_hour + 1, salaries_credited=True)
                hour_db_end = get_db_size_bytes(conn)
                hour_mb_added = (hour_db_end - hour_db_start) / (1024 * 1024)
                total_db_mb = hour_db_end / (1024 * 1024)
                print(
                    f"  [Giờ {sim_hour:02d}:00 -> {sim_hour + 1:02d}:00] "
                    f"+{total_cust_created} KH, +{total_loans_processed} HS vay, +{total_casa_txns} CASA txns"
                    f"{rep_summary} | +{hour_mb_added:.2f} MB (DB: {total_db_mb:.2f} MB)"
                )

                elapsed_hour = time.monotonic() - hour_start
                sleep_rem = max(0.0, real_seconds_per_sim_hour - elapsed_hour)
                if sleep_rem > 0:
                    time.sleep(sleep_rem)

            # Cuối ngày (sau 23:59 mô phỏng): chạy khóa sổ EOD độc quyền & kiểm tra 7 bất biến
            eod_rng = random.Random(f"{seed}-{b_date.isoformat()}-EOD")
            next_date = run_daily_risk_and_eod(conn, b_date, eod_rng, strict_invariants=True)
            save_intraday_checkpoint(conn, next_date, 0, salaries_credited=False)
            day_added_mb = (get_db_size_bytes(conn) - day_start_bytes) / (1024 * 1024)
            print(
                f"[RUN] === Hoàn tất EOD ngày {b_date} (+{day_added_mb:.2f} MB/ngày) "
                f"-> Chuyển sang ngày {next_date} (7/7 Invariants PASS) ==="
            )

    except KeyboardInterrupt:
        print("\n[RUN] Đã nhận tín hiệu dừng từ người dùng (Ctrl+C). Đã lưu checkpoint, lần sau chạy `run` sẽ tiếp tục từ giờ kế tiếp.")
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Core Banking OLTP 17-Table Traffic Simulator")
    subparsers = parser.add_subparsers(dest="command")

    # 1. backfill
    bf_parser = subparsers.add_parser("backfill", help="Chạy nhanh lịch sử N tháng (không sleep)")
    bf_parser.add_argument("--months", type=int, default=settings.backfill_months)
    bf_parser.add_argument("--initial-customers", type=int, default=settings.initial_customers)
    bf_parser.add_argument("--daily-new-customers", type=int, default=settings.daily_new_customers)
    bf_parser.add_argument("--daily-loans", type=int, default=settings.daily_loan_applications)
    bf_parser.add_argument("--seed", type=int, default=settings.seed)

    # 2. run
    run_parser = subparsers.add_parser("run", help="Chạy liên tục theo đồng hồ nén 60x")
    run_parser.add_argument("--seed", type=int, default=settings.seed)
    run_parser.add_argument(
        "--target-mb",
        type=float,
        default=settings.target_mb_per_business_day,
        help="Dung lượng mục tiêu mỗi ngày nghiệp vụ (MB, mặc định: 10.0)",
    )

    # 3. check
    subparsers.add_parser("check", help="Kiểm tra 7 bất biến sổ cái và thống kê 17 bảng")

    # 4. eod-once
    subparsers.add_parser("eod-once", help="Chạy 1 kỳ khóa sổ cuối ngày EOD")

    # 5. seed
    subparsers.add_parser("seed", help="Nạp dữ liệu danh mục tham chiếu (provinces, branches, products, rules)")

    args = parser.parse_args()
    cmd = args.command or "run"

    if cmd == "seed":
        seed_reference_main()
    elif cmd == "backfill":
        run_backfill(
            months=args.months,
            initial_customers=args.initial_customers,
            daily_new_customers=args.daily_new_customers,
            daily_loans=args.daily_loans,
            seed=args.seed,
        )
    elif cmd == "run":
        run_realtime_compressed(
            seed=getattr(args, "seed", settings.seed),
            target_mb_per_day=getattr(args, "target_mb", settings.target_mb_per_business_day),
        )
    elif cmd == "check":
        conn = get_connection()
        try:
            print_database_summary(conn)
            check_all_invariants(conn, strict=True)
        finally:
            conn.close()
    elif cmd == "eod-once":
        conn = get_connection()
        try:
            rng = random.Random(settings.seed)
            next_dt = run_daily_risk_and_eod(conn, get_current_business_date(conn), rng)
            credit_monthly_salaries(conn, next_dt)
            process_daily_repayments_and_events(conn, next_dt, rng)
            check_all_invariants(conn, strict=True)
            print(f"[EOD] Đã hoàn tất khóa sổ EOD. Ngày hạch toán mới: {next_dt}")
            print_database_summary(conn)
        finally:
            conn.close()


if __name__ == "__main__":
    main()

