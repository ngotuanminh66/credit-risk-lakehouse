"""
Bộ Kiểm thử Tự động (Golden Unit Tests & Database Invariants Integration Tests)
cho Core Banking OLTP Traffic Simulator.
Kiểm chứng khớp tuyệt đối từng đồng với các ví dụ trong prepare/rules-credit.txt.
"""

from datetime import date
import os
import sys

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from simulator.core.clock import (
    get_current_business_date,
    get_or_init_intraday_checkpoint,
    save_intraday_checkpoint,
)
from simulator.core.db import get_connection
from simulator.generators.transaction_generator import credit_monthly_salaries
from simulator.scripts.seed_reference_data import ensure_reference_data_seeded
from simulator.services.allocation_service import ScheduleState, allocate_repayment
from simulator.services.approval_service import evaluate_loan_application
from simulator.services.invariant_service import check_all_invariants
from simulator.services.schedule_service import (
    calculate_accrued_penalty_for_days,
    calculate_annuity_pmt,
    generate_repayment_schedule,
)


def test_golden_annuity_schedule():
    """
    Kiểm chứng công thức Trả đều (ANNUITY) theo đúng ví dụ trong rules-credit.txt:
    - Vay 100.000.000, lãi 24%/năm, 12 kỳ -> PMT = 9.455.960
    - Kỳ 1: lãi 2.000.000, gốc 7.455.960
    - Kỳ 2: lãi 1.850.881, gốc 7.605.079
    - Kỳ cuối (12): tổng 9.455.957 (lệch 3 đồng so với PMT vì kỳ cuối bù làm tròn)
    - Tổng gốc đúng 100.000.000, tổng lãi 13.471.517
    """
    principal = 100_000_000
    rate = 24.0
    tenure = 12

    pmt = calculate_annuity_pmt(principal, rate, tenure)
    assert pmt == 9_455_960

    sched = generate_repayment_schedule(
        principal=principal,
        annual_rate_pct=rate,
        tenure_months=tenure,
        disbursement_date=date(2025, 1, 1),
        repayment_method="ANNUITY",
    )
    assert len(sched) == 12

    # Kỳ 1
    assert sched[0].interest_due == 2_000_000
    assert sched[0].principal_due == 7_455_960

    # Kỳ 2
    assert sched[1].interest_due == 1_850_881
    assert sched[1].principal_due == 7_605_079

    # Kỳ cuối (kỳ 12)
    assert sched[-1].total_due == 9_455_957

    # Tổng gốc và tổng lãi
    assert sum(item.principal_due for item in sched) == 100_000_000
    assert sum(item.interest_due for item in sched) == 13_471_517


def test_golden_equal_principal_schedule():
    """
    Kiểm chứng công thức Gốc đều (EQUAL_PRINCIPAL) theo đúng ví dụ trong rules-credit.txt:
    - Vay 300.000.000, lãi 9,5%/năm, 60 kỳ
    - Gốc mỗi kỳ: 5.000.000
    - Lãi kỳ 1: 2.375.000
    - Lãi kỳ 2: 2.335.417
    """
    sched = generate_repayment_schedule(
        principal=300_000_000,
        annual_rate_pct=9.5,
        tenure_months=60,
        disbursement_date=date(2025, 1, 1),
        repayment_method="EQUAL_PRINCIPAL",
    )
    assert len(sched) == 60
    assert all(item.principal_due == 5_000_000 for item in sched)
    assert sched[0].interest_due == 2_375_000
    assert sched[1].interest_due == 2_335_417
    assert sum(item.principal_due for item in sched) == 300_000_000


def test_golden_overdue_penalty():
    """
    Kiểm chứng công thức tính lãi phạt quá hạn trong rules-credit.txt:
    - Gốc quá hạn 7.455.960, phạt 36%/năm, 15 ngày -> 110.307
    """
    penalty = calculate_accrued_penalty_for_days(
        overdue_principal=7_455_960,
        annual_penalty_rate_pct=36.0,
        overdue_days=15,
    )
    assert penalty == 110_307


def test_golden_repayment_allocation_waterfall():
    """
    Kiểm chứng thứ tự phân bổ tiền trả nợ (Kỳ cũ nhất -> Phạt -> Lãi -> Gốc)
    theo đúng ví dụ trong rules-credit.txt:
    - Khách trả 12.000.000 cho hai kỳ quá hạn.
    - Kỳ 1 có phạt 110.000, lãi 2.000.000, gốc 7.455.960 (tổng 9.565.960) -> PAID.
    - Số còn lại 2.434.040 vào kỳ 2: lãi 1.850.000 và gốc 584.040 -> PARTIAL.
    """
    schedules = [
        ScheduleState(
            schedule_id=101,
            installment_no=1,
            principal_due=7_455_960,
            interest_due=2_000_000,
            penalty_due=110_000,
        ),
        ScheduleState(
            schedule_id=102,
            installment_no=2,
            principal_due=7_605_079,
            interest_due=1_850_000,
            penalty_due=0,
        ),
    ]

    result = allocate_repayment(12_000_000, schedules)
    assert result.total_allocated == 12_000_000
    assert result.unallocated_excess == 0
    assert len(result.allocations) == 2

    a1, a2 = result.allocations
    assert a1.schedule_id == 101
    assert a1.penalty_amount == 110_000
    assert a1.interest_amount == 2_000_000
    assert a1.principal_amount == 7_455_960
    assert a1.amount == 9_565_960
    assert a1.new_status == "PAID"

    assert a2.schedule_id == 102
    assert a2.penalty_amount == 0
    assert a2.interest_amount == 1_850_000
    assert a2.principal_amount == 584_040
    assert a2.amount == 2_434_040
    assert a2.new_status == "PARTIAL"


def test_approval_rules_order():
    """Kiểm chứng 4 quy tắc xét duyệt theo thứ tự ưu tiên."""
    # 1. Nợ xấu (worst_debt_group = 3 > 2) -> Từ chối ngay ở bước 1
    d1 = evaluate_loan_application(
        worst_debt_group=3,
        credit_score=750,
        monthly_income=50_000_000,
        existing_monthly_debt_service=0,
        requested_amount=50_000_000,
        requested_tenure_months=12,
        annual_interest_rate=18.0,
        loan_category="UNSECURED_CONSUMER",
        repayment_method="ANNUITY",
        requires_collateral=False,
    )
    assert not d1.approved and d1.reason == "REJECTED_BAD_DEBT_GROUP"

    # 2. Điểm tín dụng thấp cho vay tín chấp (score = 600 < 620)
    d2 = evaluate_loan_application(
        worst_debt_group=1,
        credit_score=600,
        monthly_income=50_000_000,
        existing_monthly_debt_service=0,
        requested_amount=50_000_000,
        requested_tenure_months=12,
        annual_interest_rate=18.0,
        loan_category="UNSECURED_CONSUMER",
        repayment_method="ANNUITY",
        requires_collateral=False,
    )
    assert not d2.approved and d2.reason == "REJECTED_LOW_CREDIT_SCORE"

    # 3. DTI vượt ngưỡng 50%
    d3 = evaluate_loan_application(
        worst_debt_group=1,
        credit_score=700,
        monthly_income=15_000_000,
        existing_monthly_debt_service=0,
        requested_amount=100_000_000,
        requested_tenure_months=12,
        annual_interest_rate=24.0,
        loan_category="UNSECURED_CONSUMER",
        repayment_method="ANNUITY",
        requires_collateral=False,
    )
    assert not d3.approved and d3.reason == "REJECTED_HIGH_DTI"

    # 4. Thiếu LTV tài sản thế chấp (vay 500M nhưng TSĐB định giá 600M, LTV 70% = 420M)
    d4 = evaluate_loan_application(
        worst_debt_group=1,
        credit_score=700,
        monthly_income=60_000_000,
        existing_monthly_debt_service=0,
        requested_amount=500_000_000,
        requested_tenure_months=60,
        annual_interest_rate=9.5,
        loan_category="MORTGAGE",
        repayment_method="EQUAL_PRINCIPAL",
        requires_collateral=True,
        collateral_appraised_value=600_000_000,
        collateral_max_ltv_pct=70.0,
    )
    assert not d4.approved and d4.reason == "REJECTED_INSUFFICIENT_COLLATERAL_LTV"


def test_database_invariants():
    """Kiểm chứng toàn bộ 7 bất biến sổ cái trực tiếp trên PostgreSQL OLTP."""
    conn = get_connection()
    try:
        violations = check_all_invariants(conn, strict=True)
        assert all(v.violation_count == 0 for v in violations)
    finally:
        conn.close()


def test_idempotency_and_checkpoint_resume():
    """
    Kiểm chứng:
    1. ensure_reference_data_seeded() bỏ qua (trả về False) khi dữ liệu danh mục đã có sẵn.
    2. credit_monthly_salaries() gọi lặp lại nhiều lần trong cùng 1 ngày không bao giờ cộng trùng tiền.
    3. Checkpoint giờ mô phỏng (sim_internal.runtime_checkpoint) lưu và khôi phục chính xác khi dừng/bật lại.
    """
    assert ensure_reference_data_seeded() is False

    conn = get_connection()
    try:
        b_date = get_current_business_date(conn)
        # Gọi lần 1 và lần 2 trên cùng ngày payday (ví dụ ngày 5)
        payday_date = date(b_date.year, b_date.month, 5)
        credit_monthly_salaries(conn, payday_date)
        second_run_count = credit_monthly_salaries(conn, payday_date)
        assert second_run_count == 0

        # Kiểm chứng checkpoint tạm dừng ở giờ 14 và khôi phục lại
        save_intraday_checkpoint(conn, b_date, 14, salaries_credited=True)
        resumed_hour, sal_flag = get_or_init_intraday_checkpoint(conn, b_date)
        assert resumed_hour == 14
        assert sal_flag is True

        # Đặt lại về 0 sau khi test
        save_intraday_checkpoint(conn, b_date, 0, salaries_credited=False)

        # Đảm bảo cả 7 bất biến vẫn PASS tuyệt đối
        violations = check_all_invariants(conn, strict=True)
        assert all(v.violation_count == 0 for v in violations)
    finally:
        conn.close()


def test_all_status_and_enum_values_populated():
    """
    Kiểm chứng toàn bộ các giá trị CHECK (status, type, stage, channel)
    trên các bảng OLTP đều có dữ liệu thực tế (MISSING = []).
    """
    expected_enums = [
        ("staff", "status", ["ACTIVE", "ON_LEAVE", "TERMINATED"]),
        ("customers", "kyc_status", ["PENDING", "VERIFIED", "FROZEN", "CLOSED"]),
        ("customers", "gender", ["MALE", "FEMALE", "OTHER"]),
        ("customer_addresses", "address_type", ["PERMANENT", "RESIDENTIAL", "WORKPLACE"]),
        ("customer_employment", "employment_type", ["FULL_TIME", "CONTRACT", "SELF_EMPLOYED", "UNEMPLOYED"]),
        ("credit_assessments", "assessment_trigger", ["ONBOARDING", "LOAN_APPLICATION", "PERIODIC_REVIEW", "COB_DPD_DOWNGRADE"]),
        ("accounts", "account_type", ["CASA_INDIVIDUAL", "SALARY_ACCOUNT", "DISBURSEMENT_ESCROW"]),
        ("accounts", "status", ["ACTIVE", "DORMANT", "BLOCKED", "CLOSED"]),
        ("loan_applications", "status", ["PENDING", "UNDER_REVIEW", "APPROVED", "REJECTED", "DISBURSED", "CANCELLED"]),
        ("loan_contracts", "status", ["ACTIVE", "OVERDUE", "RESTRUCTURED", "CLOSED", "WRITTEN_OFF"]),
        ("account_transactions", "txn_type", ["CASH_DEPOSIT", "SALARY_CREDIT", "LOAN_DISBURSEMENT", "LOAN_REPAYMENT_DEBIT", "REVERSAL"]),
        ("account_transactions", "channel", ["CORE_SYSTEM", "AUTO_DEBIT_COB", "MOBILE_BANKING", "BRANCH_COUNTER", "NAPAS_247"]),
        ("loan_schedules", "status", ["UNPAID", "PARTIAL", "PAID", "OVERDUE"]),
        ("loan_repayments", "txn_type", ["SCHEDULED_PAYMENT", "OVERDUE_SETTLEMENT", "EARLY_SETTLEMENT", "REVERSAL"]),
        ("loan_repayments", "payment_channel", ["AUTO_DEBIT", "MOBILE_BANKING", "BRANCH_COUNTER", "CORE_ADJUSTMENT"]),
        ("collaterals", "collateral_type", ["REAL_ESTATE", "APARTMENT", "AUTOMOBILE", "SAVINGS_DEPOSIT"]),
        ("collaterals", "status", ["PLEDGED", "REVALUED", "RELEASED", "LIQUIDATED"]),
        ("collection_cases", "stage", ["EARLY_REMINDER_SMS", "CALL_COLLECTION", "FIELD_VISIT", "COLLATERAL_SEIZURE", "LEGAL_LITIGATION"]),
        ("collection_cases", "resolution_status", ["OPEN", "PROMISE_KEPT", "PROMISE_BROKEN", "CURED", "WRITTEN_OFF"]),
    ]
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            for tbl, col, allowed in expected_enums:
                cur.execute(f"SELECT DISTINCT {col} FROM public.{tbl};")
                present = {r[0] for r in cur.fetchall()}
                missing = [v for v in allowed if v not in present]
                assert not missing, f"Bảng public.{tbl}.{col} còn thiếu các giá trị: {missing}"
    finally:
        conn.close()



