"""
Dịch vụ Khóa sổ Cuối ngày (EOD / COB Service) & Cập nhật DPD / Nhóm nợ / Thu hồi nợ.
Thực thi độc quyền qua pg_advisory_lock theo đúng thứ tự trong rules-credit.txt:
1. Đánh dấu kỳ quá hạn (due_date < business_date mà chưa PAID -> OVERDUE).
2. Tính lãi phạt cho các kỳ OVERDUE.
3. Tính DPD, cập nhật loan_contracts (days_past_due, debt_group, status) & sinh credit_assessments khi hạ nhóm nợ.
4. Cập nhật customers.worst_debt_group.
5. Mở / nâng bậc / đóng hồ sơ thu hồi nợ (collection_cases).
6. Kiểm tra toàn bộ 7 bất biến (Invariants).
7. Tăng ngày nghiệp vụ (current_business_date + 1).
"""

from datetime import date, timedelta
from simulator.core.db import atomic_tx, exclusive_eod_lock
from simulator.services.invariant_service import check_all_invariants


def map_dpd_to_collection_stage(dpd: int) -> str:
    if dpd <= 10:
        return "EARLY_REMINDER_SMS"
    if dpd <= 30:
        return "CALL_COLLECTION"
    if dpd <= 90:
        return "FIELD_VISIT"
    if dpd <= 180:
        return "COLLATERAL_SEIZURE"
    return "LEGAL_LITIGATION"


def sync_single_loan_dpd_and_customer_group(
    cur,
    loan_id: int,
    customer_id: int,
    business_date: date,
) -> None:
    """
    Tính lại ngay lập tức DPD, debt_group của 1 hợp đồng và worst_debt_group của khách hàng
    ngay sau khi khách trả nợ, tất toán sớm hoặc đảo bút toán trong ngày.
    """
    cur.execute(
        """
        SELECT MIN(due_date)
        FROM public.loan_schedules
        WHERE loan_id = %s
          AND status <> 'PAID'
          AND due_date < %s;
        """,
        (loan_id, business_date),
    )
    oldest_unpaid_due = cur.fetchone()[0]
    new_dpd = (business_date - oldest_unpaid_due).days if oldest_unpaid_due else 0

    cur.execute(
        """
        SELECT group_code
        FROM public.debt_group_rules
        WHERE %s BETWEEN min_dpd AND max_dpd
        LIMIT 1;
        """,
        (new_dpd,),
    )
    new_group = int(cur.fetchone()[0])

    cur.execute(
        """
        UPDATE public.loan_contracts
        SET days_past_due = CASE WHEN status IN ('CLOSED', 'WRITTEN_OFF') THEN 0 ELSE %s END,
            debt_group = CASE WHEN status IN ('CLOSED', 'WRITTEN_OFF') THEN 1 ELSE %s END,
            status = CASE
                WHEN status IN ('CLOSED', 'WRITTEN_OFF') THEN status
                WHEN status = 'RESTRUCTURED' AND %s > 0 THEN 'RESTRUCTURED'
                WHEN %s > 0 THEN 'OVERDUE'
                ELSE 'ACTIVE'
            END,
            updated_at = CURRENT_TIMESTAMP
        WHERE loan_id = %s;
        """,
        (new_dpd, new_group, new_dpd, new_dpd, loan_id),
    )

    # Nếu hợp đồng về DPD = 0 hoặc CLOSED thì đóng các hồ sơ thu hồi nợ đang mở
    if new_dpd == 0:
        cur.execute(
            """
            UPDATE public.collection_cases
            SET resolution_status = CASE
                    WHEN promised_to_pay_date IS NOT NULL AND %s <= promised_to_pay_date
                        THEN 'PROMISE_KEPT'
                    ELSE 'CURED'
                END,
                closed_business_date = %s,
                updated_at = CURRENT_TIMESTAMP
            WHERE loan_id = %s
              AND closed_business_date IS NULL;
            """,
            (business_date, business_date, loan_id),
        )

    # Cập nhật worst_debt_group của khách hàng
    cur.execute(
        """
        UPDATE public.customers
        SET worst_debt_group = COALESCE(
                (
                    SELECT MAX(debt_group)
                    FROM public.loan_contracts
                    WHERE customer_id = %s
                      AND status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
                ),
                1
            ),
            updated_at = CURRENT_TIMESTAMP
        WHERE customer_id = %s;
        """,
        (customer_id, customer_id),
    )


def run_eod_batch(conn, strict_invariants: bool = True) -> date:
    """
    Chạy quy trình khóa sổ cuối ngày (EOD/COB) độc quyền.
    Trả về ngày nghiệp vụ mới sau khi đã tăng +1 ngày.
    """
    with exclusive_eod_lock(conn):
        with atomic_tx(conn) as cur:
            # Đánh dấu trạng thái COB_RUNNING
            cur.execute(
                """
                UPDATE public.system_state
                SET system_status = 'COB_RUNNING',
                    updated_at = CURRENT_TIMESTAMP
                WHERE state_id = 1
                RETURNING current_business_date;
                """
            )
            business_date: date = cur.fetchone()[0]

            # Bước 1: Đánh dấu các kỳ có due_date < business_date mà chưa PAID thành OVERDUE
            cur.execute(
                """
                UPDATE public.loan_schedules ls
                SET status = 'OVERDUE',
                    updated_at = CURRENT_TIMESTAMP
                FROM public.loan_contracts lc
                WHERE ls.loan_id = lc.loan_id
                  AND lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
                  AND ls.status IN ('UNPAID', 'PARTIAL')
                  AND ls.due_date < %s;
                """,
                (business_date,),
            )

            # Bước 2: Tính lãi phạt quá hạn cho các kỳ đang OVERDUE
            # Khi principal_paid = 0: tính lũy kế theo số ngày quá hạn để khớp tuyệt đối công thức chuẩn
            # Khi principal_paid > 0: cộng thêm phần phạt ngày hôm nay trên gốc quá hạn còn lại
            cur.execute(
                """
                UPDATE public.loan_schedules ls
                SET penalty_due = CASE
                        WHEN ls.principal_paid = 0 THEN GREATEST(
                            ls.penalty_paid,
                            ROUND(
                                (ls.principal_due - ls.principal_paid)
                                * (lc.annual_interest_rate * lp.overdue_penalty_rate / 10000.0)
                                * (%s - ls.due_date)
                                / 365.0,
                                0
                            )
                        )
                        ELSE GREATEST(
                            ls.penalty_paid,
                            ls.penalty_due + ROUND(
                                (ls.principal_due - ls.principal_paid)
                                * (lc.annual_interest_rate * lp.overdue_penalty_rate / 10000.0)
                                / 365.0,
                                0
                            )
                        )
                    END,
                    updated_at = CURRENT_TIMESTAMP
                FROM public.loan_contracts lc
                JOIN public.loan_products lp ON lp.product_id = lc.product_id
                WHERE ls.loan_id = lc.loan_id
                  AND lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
                  AND ls.status = 'OVERDUE'
                  AND ls.due_date < %s
                  AND (ls.principal_due - ls.principal_paid) > 0;
                """,
                (business_date, business_date),
            )

            # Bước 3: Tính DPD & cập nhật loan_contracts (days_past_due, debt_group, status)
            # Lưu lại các hợp đồng bị nhảy tăng nhóm nợ để ghi nhận credit_assessments (COB_DPD_DOWNGRADE)
            cur.execute(
                """
                WITH loan_dpd AS (
                    SELECT
                        lc.loan_id,
                        lc.customer_id,
                        lc.branch_id,
                        lc.debt_group AS old_debt_group,
                        COALESCE(
                            GREATEST(0, (%s - MIN(ls.due_date) FILTER (WHERE ls.status <> 'PAID' AND ls.due_date < %s))),
                            0
                        ) AS new_dpd
                    FROM public.loan_contracts lc
                    LEFT JOIN public.loan_schedules ls ON ls.loan_id = lc.loan_id
                    WHERE lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
                    GROUP BY lc.loan_id, lc.customer_id, lc.branch_id, lc.debt_group
                ),
                mapped_group AS (
                    SELECT
                        ld.loan_id,
                        ld.customer_id,
                        ld.branch_id,
                        ld.old_debt_group,
                        ld.new_dpd,
                        dgr.group_code AS new_debt_group
                    FROM loan_dpd ld
                    JOIN public.debt_group_rules dgr
                      ON ld.new_dpd BETWEEN dgr.min_dpd AND dgr.max_dpd
                ),
                updated_contracts AS (
                    UPDATE public.loan_contracts lc
                    SET days_past_due = mg.new_dpd,
                        debt_group = mg.new_debt_group,
                        status = CASE
                            WHEN mg.new_dpd = 0 THEN 'ACTIVE'
                            WHEN lc.status = 'RESTRUCTURED' THEN 'RESTRUCTURED'
                            WHEN mg.new_dpd BETWEEN 35 AND 90 AND MOD(lc.loan_id, 12) = 0 THEN 'RESTRUCTURED'
                            ELSE 'OVERDUE'
                        END,
                        updated_at = CURRENT_TIMESTAMP
                    FROM mapped_group mg
                    WHERE lc.loan_id = mg.loan_id
                      AND (
                          lc.days_past_due <> mg.new_dpd
                          OR lc.debt_group <> mg.new_debt_group
                          OR (mg.new_dpd > 0 AND lc.status = 'ACTIVE')
                          OR (mg.new_dpd = 0 AND lc.status IN ('OVERDUE', 'RESTRUCTURED'))
                      )
                    RETURNING lc.loan_id, lc.customer_id, mg.old_debt_group, lc.debt_group AS new_debt_group
                )
                INSERT INTO public.credit_assessments (
                    customer_id, evaluated_by_staff_id, business_date,
                    score, internal_risk_grade, dti_ratio,
                    recommended_credit_limit, assessment_trigger
                )
                SELECT
                    uc.customer_id,
                    NULL,
                    %s,
                    GREATEST(300, c.credit_score - (uc.new_debt_group - uc.old_debt_group) * 35),
                    CASE
                        WHEN uc.new_debt_group = 2 THEN 'BB'
                        WHEN uc.new_debt_group = 3 THEN 'B'
                        WHEN uc.new_debt_group = 4 THEN 'CCC'
                        ELSE 'D'
                    END,
                    45.00,
                    0.00,
                    'COB_DPD_DOWNGRADE'
                FROM updated_contracts uc
                JOIN public.customers c ON c.customer_id = uc.customer_id
                WHERE uc.new_debt_group > uc.old_debt_group;
                """,
                (business_date, business_date, business_date),
            )

            # Bước 4: Cập nhật customers.worst_debt_group
            cur.execute(
                """
                WITH cust_target AS (
                    SELECT
                        c.customer_id,
                        COALESCE(MAX(lc.debt_group), 1) AS target_group
                    FROM public.customers c
                    LEFT JOIN public.loan_contracts lc
                      ON lc.customer_id = c.customer_id
                     AND lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
                    GROUP BY c.customer_id
                )
                UPDATE public.customers c
                SET worst_debt_group = ct.target_group,
                    credit_score = CASE
                        WHEN ct.target_group > c.worst_debt_group
                            THEN GREATEST(300, c.credit_score - (ct.target_group - c.worst_debt_group) * 25)
                        ELSE c.credit_score
                    END,
                    updated_at = CURRENT_TIMESTAMP
                FROM cust_target ct
                WHERE c.customer_id = ct.customer_id
                  AND c.worst_debt_group <> ct.target_group;
                """
            )

            # Bước 5a: Đóng các hồ sơ thu hồi nợ mà hợp đồng đã về DPD = 0 hoặc CLOSED
            cur.execute(
                """
                UPDATE public.collection_cases cc
                SET resolution_status = CASE
                        WHEN cc.promised_to_pay_date IS NOT NULL AND %s <= cc.promised_to_pay_date
                            THEN 'PROMISE_KEPT'
                        ELSE 'CURED'
                    END,
                    closed_business_date = %s,
                    updated_at = CURRENT_TIMESTAMP
                FROM public.loan_contracts lc
                WHERE cc.loan_id = lc.loan_id
                  AND cc.closed_business_date IS NULL
                  AND (lc.days_past_due = 0 OR lc.status = 'CLOSED');
                """,
                (business_date, business_date),
            )

            # Bước 5b: Nâng bậc stage (gồm cả COLLATERAL_SEIZURE & LEGAL_LITIGATION) và đánh dấu PROMISE_BROKEN
            cur.execute(
                """
                UPDATE public.collection_cases cc
                SET stage = CASE
                        WHEN lc.days_past_due <= 10 THEN 'EARLY_REMINDER_SMS'
                        WHEN lc.days_past_due <= 30 THEN 'CALL_COLLECTION'
                        WHEN lc.days_past_due <= 90 THEN 'FIELD_VISIT'
                        WHEN lc.days_past_due <= 180 THEN 'COLLATERAL_SEIZURE'
                        ELSE 'LEGAL_LITIGATION'
                    END,
                    resolution_status = CASE
                        WHEN cc.promised_to_pay_date IS NOT NULL
                             AND %s > cc.promised_to_pay_date
                             AND cc.resolution_status = 'OPEN'
                            THEN 'PROMISE_BROKEN'
                        ELSE cc.resolution_status
                    END,
                    updated_at = CURRENT_TIMESTAMP
                FROM public.loan_contracts lc
                WHERE cc.loan_id = lc.loan_id
                  AND cc.closed_business_date IS NULL
                  AND lc.days_past_due >= 1;
                """,
                (business_date,),
            )

            # Bước 5c: Mở mới collection_cases cho các hợp đồng có DPD >= 1 chưa có hồ sơ mở
            cur.execute(
                """
                INSERT INTO public.collection_cases (
                    loan_id,
                    assigned_staff_id,
                    opened_business_date,
                    stage,
                    dpd_at_opening,
                    promised_to_pay_date,
                    promised_amount,
                    resolution_status
                )
                SELECT
                    lc.loan_id,
                    (
                        SELECT s.staff_id
                        FROM public.staff s
                        WHERE s.branch_id = lc.branch_id
                          AND s.role_code = 'COLLECTION_SPECIALIST'
                          AND s.status = 'ACTIVE'
                        ORDER BY s.staff_id
                        LIMIT 1
                    ),
                    %s,
                    CASE
                        WHEN lc.days_past_due <= 10 THEN 'EARLY_REMINDER_SMS'
                        WHEN lc.days_past_due <= 30 THEN 'CALL_COLLECTION'
                        WHEN lc.days_past_due <= 90 THEN 'FIELD_VISIT'
                        WHEN lc.days_past_due <= 180 THEN 'COLLATERAL_SEIZURE'
                        ELSE 'LEGAL_LITIGATION'
                    END,
                    lc.days_past_due,
                    CASE WHEN MOD(lc.loan_id, 3) = 0 THEN (%s::date + INTERVAL '5 days')::date ELSE NULL END,
                    CASE WHEN MOD(lc.loan_id, 3) = 0 THEN lc.outstanding_principal * 0.10 ELSE NULL END,
                    'OPEN'
                FROM public.loan_contracts lc
                WHERE lc.status IN ('OVERDUE', 'RESTRUCTURED')
                  AND lc.days_past_due >= 1
                  AND NOT EXISTS (
                      SELECT 1
                      FROM public.collection_cases cc
                      WHERE cc.loan_id = lc.loan_id
                        AND cc.closed_business_date IS NULL
                  );
                """,
                (business_date, business_date),
            )

            # Bước 5d: Xử lý xóa nợ ngoại bảng (WRITTEN_OFF) đối với một số khoản nợ Nhóm 5 quá hạn sâu (DPD > 365)
            # Đồng bộ: loan_contracts.status -> WRITTEN_OFF, collection_cases.resolution_status -> WRITTEN_OFF,
            # collaterals.status -> LIQUIDATED, và tính lại customers.worst_debt_group
            cur.execute(
                """
                WITH wo_loans AS (
                    UPDATE public.loan_contracts
                    SET status = 'WRITTEN_OFF',
                        updated_at = CURRENT_TIMESTAMP
                    WHERE status = 'OVERDUE'
                      AND debt_group = 5
                      AND days_past_due > 365
                      AND MOD(loan_id, 4) = 0
                    RETURNING loan_id, customer_id
                ),
                wo_cases AS (
                    UPDATE public.collection_cases cc
                    SET resolution_status = 'WRITTEN_OFF',
                        closed_business_date = %s,
                        updated_at = CURRENT_TIMESTAMP
                    FROM wo_loans wl
                    WHERE cc.loan_id = wl.loan_id
                      AND cc.closed_business_date IS NULL
                ),
                wo_collaterals AS (
                    UPDATE public.collaterals col
                    SET status = 'LIQUIDATED',
                        updated_at = CURRENT_TIMESTAMP
                    FROM wo_loans wl
                    WHERE col.loan_id = wl.loan_id
                      AND col.status IN ('PLEDGED', 'REVALUED')
                )
                SELECT COUNT(*) FROM wo_loans;
                """,
                (business_date,),
            )
            if int(cur.fetchone()[0]) > 0:
                cur.execute(
                    """
                    WITH cust_target AS (
                        SELECT
                            c.customer_id,
                            COALESCE(MAX(lc.debt_group), 1) AS target_group
                        FROM public.customers c
                        LEFT JOIN public.loan_contracts lc
                          ON lc.customer_id = c.customer_id
                         AND lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
                        GROUP BY c.customer_id
                    )
                    UPDATE public.customers c
                    SET worst_debt_group = ct.target_group,
                        updated_at = CURRENT_TIMESTAMP
                    FROM cust_target ct
                    WHERE c.customer_id = ct.customer_id
                      AND c.worst_debt_group <> ct.target_group;
                    """
                )

            # Bước 5e: Định giá lại định kỳ tài sản đảm bảo (collaterals.status = 'REVALUED')
            # Giả lập biến động giảm giá thị trường BĐS trên một số TSĐB để tự động sinh các ca vượt ngưỡng LTV (Case 3)
            cur.execute(
                """
                UPDATE public.collaterals col
                SET status = 'REVALUED',
                    appraised_value = CASE
                        WHEN col.collateral_type = 'REAL_ESTATE' AND MOD(col.collateral_id, 6) = 0
                            THEN GREATEST(
                                1000000,
                                ROUND(lc.outstanding_principal / (col.max_ltv_ratio / 100.0) * 0.82, 0)
                            )
                        ELSE col.appraised_value
                    END,
                    last_valuation_business_date = %s,
                    updated_at = CURRENT_TIMESTAMP
                FROM public.loan_contracts lc
                WHERE col.loan_id = lc.loan_id
                  AND lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
                  AND lc.outstanding_principal > 0
                  AND col.status = 'PLEDGED'
                  AND (%s::date - col.last_valuation_business_date) >= 15
                  AND MOD(col.collateral_id, 8) = 0;
                """,
                (business_date, business_date),
            )

            # Bước 6: Tăng ngày nghiệp vụ sang ngày kế tiếp và mở lại trạng thái hệ thống OPEN
            next_business_date = business_date + timedelta(days=1)
            cur.execute(
                """
                UPDATE public.system_state
                SET previous_business_date = current_business_date,
                    current_business_date = %s,
                    system_status = 'OPEN',
                    cob_sequence_no = cob_sequence_no + 1,
                    updated_at = CURRENT_TIMESTAMP
                WHERE state_id = 1;
                """,
                (next_business_date,),
            )

        # Bước 7: Kiểm tra 7 bất biến sổ cái ngay sau khi commit EOD
        check_all_invariants(conn, strict=strict_invariants)
        return next_business_date

