"""
Module sinh dữ liệu Hồ sơ Vay, Hợp đồng Tín dụng, Giải ngân, Lịch trả nợ & Tài sản đảm bảo:
- public.loan_applications
- public.credit_assessments (trigger = 'LOAN_APPLICATION')
- public.loan_contracts
- public.account_transactions (txn_type = 'LOAN_DISBURSEMENT')
- public.loan_schedules
- public.collaterals
Đảm bảo toàn bộ bước Duyệt -> Giải ngân -> Lịch trả nợ -> TSĐB nằm trong 1 DB Transaction nguyên tử,
khóa dòng tài khoản (SELECT ... FOR UPDATE) trước khi ghi hợp đồng.
"""

import random
from datetime import date
from typing import Optional, Tuple
from psycopg2.extras import execute_values
from simulator.core.clock import add_months
from simulator.core.db import atomic_tx
from simulator.core.money import round_vnd
from simulator.core.refno import make_txn_ref
from simulator.services.approval_service import evaluate_loan_application
from simulator.services.schedule_service import generate_repayment_schedule

LOAN_PURPOSES = {
    "UNSECURED_CONSUMER": [
        "Vay tiêu dùng cá nhân mua sắm nội thất",
        "Vay chi tiêu du lịch và giáo dục gia đình",
        "Vay tiêu dùng tín chấp theo lương",
    ],
    "MORTGAGE": [
        "Vay mua nhà phố để ở",
        "Vay mua căn hộ chung cư thương mại",
        "Vay nhận chuyển nhượng quyền sử dụng đất ở",
    ],
    "AUTO_LOAN": [
        "Vay mua xe ô tô phục vụ đi lại gia đình",
        "Vay mua xe ô tô 7 chỗ mới",
    ],
    "BUSINESS_HOUSEHOLD": [
        "Vay bổ sung vốn lưu động hộ kinh doanh",
        "Vay nhập hàng hóa kinh doanh thương mại",
    ],
}

COLLATERAL_TYPES_BY_CATEGORY = {
    "MORTGAGE": ("REAL_ESTATE", "APARTMENT"),
    "AUTO_LOAN": ("AUTOMOBILE",),
    "BUSINESS_HOUSEHOLD": ("REAL_ESTATE", "SAVINGS_DEPOSIT"),
}


def process_single_loan_application(
    conn,
    customer_id: int,
    business_date: date,
    rng: random.Random,
) -> Tuple[int, Optional[int], str]:
    """
    Tạo và xử lý trọn vẹn 1 hồ sơ đăng ký vay cho customer_id.
    Trả về (application_id, loan_id_if_disbursed, final_status).
    """
    with atomic_tx(conn) as cur:
        # 1. Đọc thông tin khách hàng, thu nhập và tài khoản CASA
        cur.execute(
            """
            SELECT
                c.customer_id,
                c.managing_branch_id,
                c.credit_score,
                c.worst_debt_group,
                ce.monthly_income,
                a.account_id,
                b.province_code
            FROM public.customers c
            JOIN public.customer_employment ce
              ON ce.customer_id = c.customer_id AND ce.is_current = TRUE
            JOIN public.accounts a
              ON a.customer_id = c.customer_id AND a.status = 'ACTIVE'
            JOIN public.branches b
              ON b.branch_id = c.managing_branch_id
            WHERE c.customer_id = %s
            ORDER BY a.account_id
            LIMIT 1;
            """,
            (customer_id,),
        )
        cust_row = cur.fetchone()
        if not cust_row:
            return 0, None, "SKIPPED"

        (
            _,
            branch_id,
            credit_score,
            worst_debt_group,
            monthly_income_dec,
            account_id,
            province_code,
        ) = cust_row
        monthly_income = round_vnd(monthly_income_dec)

        # 2. Tính nghĩa vụ trả nợ hàng tháng hiện tại của khách hàng
        cur.execute(
            """
            SELECT COALESCE(SUM(ls.principal_due + ls.interest_due), 0)
            FROM public.loan_contracts lc
            JOIN LATERAL (
                SELECT principal_due, interest_due
                FROM public.loan_schedules s
                WHERE s.loan_id = lc.loan_id
                  AND s.status <> 'PAID'
                ORDER BY s.installment_no
                LIMIT 1
            ) ls ON TRUE
            WHERE lc.customer_id = %s
              AND lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED');
            """,
            (customer_id,),
        )
        existing_monthly_debt = round_vnd(cur.fetchone()[0])

        # 3. Chọn sản phẩm vay ngẫu nhiên (ưu tiên tín chấp và mua xe/hộ KD để kỳ hạn 6-36 tháng xoay vòng nhanh)
        cur.execute(
            """
            SELECT
                product_id, product_code, loan_category, repayment_method,
                base_interest_rate, min_tenure_months, max_tenure_months, requires_collateral
            FROM public.loan_products
            WHERE is_active = TRUE
            ORDER BY product_id;
            """
        )
        products = cur.fetchall()
        product = rng.choices(
            products,
            weights=[0.32, 0.28, 0.10, 0.10, 0.10, 0.10][: len(products)],
            k=1,
        )[0]
        (
            product_id,
            product_code,
            loan_category,
            repayment_method,
            base_rate_dec,
            min_tenure,
            max_tenure,
            requires_collateral,
        ) = product
        annual_rate = float(base_rate_dec)

        # Chọn kỳ hạn và số tiền vay phù hợp
        if loan_category == "UNSECURED_CONSUMER":
            tenure_options = [t for t in (6, 9, 12, 18, 24) if min_tenure <= t <= max_tenure]
            tenure = rng.choice(tenure_options or [12])
            requested_amount = round_vnd(rng.randint(20, 90) * 1_000_000)
        elif loan_category == "AUTO_LOAN":
            tenure = rng.choice([12, 24, 36, 48])
            requested_amount = round_vnd(rng.randint(150, 450) * 1_000_000)
        elif loan_category == "BUSINESS_HOUSEHOLD":
            tenure = rng.choice([6, 12, 18, 24, 36])
            requested_amount = round_vnd(rng.randint(80, 300) * 1_000_000)
        else:  # MORTGAGE
            tenure = rng.choice([24, 36, 60, 84, 120])
            requested_amount = round_vnd(rng.randint(250, 800) * 1_000_000)

        # 4. Sinh thông tin tài sản đảm bảo dự kiến (nếu sản phẩm yêu cầu)
        collateral_value = None
        collateral_ltv = 70.0
        if requires_collateral:
            # 92% đủ LTV, 8% định giá thấp để có hồ sơ bị từ chối theo quy tắc 4
            if rng.random() < 0.92:
                collateral_value = round_vnd(requested_amount * rng.uniform(1.5, 2.2))
            else:
                collateral_value = round_vnd(requested_amount * rng.uniform(0.9, 1.2))

        # 5. Chọn cán bộ tín dụng và cán bộ phê duyệt tại chi nhánh
        cur.execute(
            """
            SELECT role_code, staff_id
            FROM public.staff
            WHERE branch_id = %s AND status = 'ACTIVE';
            """,
            (branch_id,),
        )
        branch_staff = cur.fetchall()
        officer_ids = [sid for rcode, sid in branch_staff if rcode == "CREDIT_OFFICER"]
        approver_ids = [sid for rcode, sid in branch_staff if rcode == "RISK_APPROVER"]
        credit_officer_id = rng.choice(officer_ids) if officer_ids else branch_staff[0][1]
        approver_staff_id = rng.choice(approver_ids) if approver_ids else credit_officer_id

        # 6. Chạy bộ quy tắc thẩm định 4 bước
        decision = evaluate_loan_application(
            worst_debt_group=worst_debt_group,
            credit_score=credit_score,
            monthly_income=monthly_income,
            existing_monthly_debt_service=existing_monthly_debt,
            requested_amount=requested_amount,
            requested_tenure_months=tenure,
            annual_interest_rate=annual_rate,
            loan_category=loan_category,
            repayment_method=repayment_method,
            requires_collateral=requires_collateral,
            collateral_appraised_value=collateral_value,
            collateral_max_ltv_pct=collateral_ltv,
        )

        # 7. Ghi nhận kết quả thẩm định vào credit_assessments
        cur.execute(
            """
            INSERT INTO public.credit_assessments (
                customer_id, evaluated_by_staff_id, business_date,
                score, internal_risk_grade, dti_ratio,
                recommended_credit_limit, assessment_trigger
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, 'LOAN_APPLICATION');
            """,
            (
                customer_id,
                approver_staff_id,
                business_date,
                credit_score,
                decision.internal_risk_grade,
                decision.dti_ratio,
                decision.recommended_limit,
            ),
        )

        # 8. Tạo hồ sơ đăng ký vay (loan_applications) với đầy đủ 6 trạng thái thực tế:
        #    PENDING, UNDER_REVIEW, APPROVED, REJECTED, DISBURSED, CANCELLED
        cur.execute("SELECT COALESCE(MAX(application_id), 0) + 1 FROM public.loan_applications;")
        next_app_seq = int(cur.fetchone()[0])
        app_no = f"APP-{business_date.strftime('%Y%m%d')}-{next_app_seq:07d}"
        purpose = rng.choice(LOAN_PURPOSES.get(loan_category, ["Vay tiêu dùng cá nhân"]))

        if not decision.approved:
            app_status = "REJECTED"
            final_approved_amt = 0
            final_approver_id = approver_staff_id
            final_decision_date = business_date
        else:
            stage_roll = rng.random()
            if stage_roll < 0.72:
                app_status = "DISBURSED"
                final_approved_amt = decision.approved_amount
                final_approver_id = approver_staff_id
                final_decision_date = business_date
            elif stage_roll < 0.80:
                app_status = "CANCELLED"
                final_approved_amt = decision.approved_amount
                final_approver_id = approver_staff_id
                final_decision_date = business_date
            elif stage_roll < 0.87:
                app_status = "APPROVED"
                final_approved_amt = decision.approved_amount
                final_approver_id = approver_staff_id
                final_decision_date = business_date
            elif stage_roll < 0.94:
                app_status = "UNDER_REVIEW"
                final_approved_amt = None
                final_approver_id = approver_staff_id
                final_decision_date = None
            else:
                app_status = "PENDING"
                final_approved_amt = None
                final_approver_id = None
                final_decision_date = None

        if not decision.approved:
            app_status = "REJECTED"
            final_approved_amt = 0
            final_approver_id = approver_staff_id
            final_decision_date = business_date
        else:
            stage_roll = rng.random()
            if stage_roll < 0.84:
                app_status = "DISBURSED"
                final_approved_amt = decision.approved_amount
                final_approver_id = approver_staff_id
                final_decision_date = business_date
            elif stage_roll < 0.89:
                app_status = "CANCELLED"
                final_approved_amt = decision.approved_amount
                final_approver_id = approver_staff_id
                final_decision_date = business_date
            elif stage_roll < 0.93:
                app_status = "APPROVED"
                final_approved_amt = decision.approved_amount
                final_approver_id = approver_staff_id
                final_decision_date = business_date
            elif stage_roll < 0.97:
                app_status = "UNDER_REVIEW"
                final_approved_amt = None
                final_approver_id = approver_staff_id
                final_decision_date = None
            else:
                app_status = "PENDING"
                final_approved_amt = None
                final_approver_id = None
                final_decision_date = None

        cur.execute(
            """
            INSERT INTO public.loan_applications (
                application_no, customer_id, product_id, branch_id,
                credit_officer_id, approver_staff_id, requested_amount,
                approved_amount, requested_tenure_months, loan_purpose,
                status, applied_business_date, decision_business_date
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING application_id;
            """,
            (
                app_no,
                customer_id,
                product_id,
                branch_id,
                credit_officer_id,
                final_approver_id,
                requested_amount,
                final_approved_amt,
                tenure,
                purpose,
                app_status,
                business_date,
                final_decision_date,
            ),
        )
        application_id = int(cur.fetchone()[0])

        if app_status != "DISBURSED":
            return application_id, None, app_status

        # 9. Nếu được duyệt -> Khóa tài khoản CASA trước khi tạo hợp đồng & giải ngân
        cur.execute(
            "SELECT account_id, balance FROM public.accounts WHERE account_id = %s FOR UPDATE;",
            (account_id,),
        )
        _, current_balance_dec = cur.fetchone()
        disbursed_amount = decision.approved_amount
        new_balance = round_vnd(current_balance_dec) + disbursed_amount

        schedule_items = generate_repayment_schedule(
            principal=disbursed_amount,
            annual_rate_pct=annual_rate,
            tenure_months=tenure,
            disbursement_date=business_date,
            repayment_method=repayment_method,
        )
        maturity_date = schedule_items[-1].due_date
        contract_no = f"LN-{business_date.strftime('%Y%m%d')}-{application_id:07d}"

        # 10. Chèn hợp đồng tín dụng (loan_contracts)
        cur.execute(
            """
            INSERT INTO public.loan_contracts (
                contract_no, application_id, customer_id, product_id, branch_id,
                disbursement_account_id, repayment_account_id, disbursed_amount,
                outstanding_principal, accrued_interest, annual_interest_rate,
                tenure_months, disbursement_business_date, maturity_date,
                days_past_due, debt_group, status
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 0.00, %s, %s, %s, %s, 0, 1, 'ACTIVE')
            RETURNING loan_id;
            """,
            (
                contract_no,
                application_id,
                customer_id,
                product_id,
                branch_id,
                account_id,
                account_id,
                disbursed_amount,
                disbursed_amount,
                annual_rate,
                tenure,
                business_date,
                maturity_date,
            ),
        )
        loan_id = int(cur.fetchone()[0])

        # 11. Ghi sổ cái giao dịch giải ngân trên CASA & cập nhật số dư tài khoản
        disb_ref_no = make_txn_ref("DSB", loan_id, business_date, 0, 1)
        cur.execute(
            """
            INSERT INTO public.account_transactions (
                txn_ref_no, account_id, related_loan_id, business_date,
                txn_type, reversal_of_txn_id, amount, balance_after,
                channel, narrative
            )
            VALUES (%s, %s, %s, %s, 'LOAN_DISBURSEMENT', NULL, %s, %s, 'CORE_SYSTEM', %s)
            RETURNING txn_id;
            """,
            (
                disb_ref_no,
                account_id,
                loan_id,
                business_date,
                disbursed_amount,
                new_balance,
                f"Giải ngân hợp đồng tín dụng {contract_no}",
            ),
        )
        disb_txn_id = int(cur.fetchone()[0])

        cur.execute(
            "UPDATE public.accounts SET balance = %s, updated_at = CURRENT_TIMESTAMP WHERE account_id = %s;",
            (new_balance, account_id),
        )

        cur.execute(
            "UPDATE public.loan_contracts SET disbursement_txn_id = %s WHERE loan_id = %s;",
            (disb_txn_id, loan_id),
        )

        # 12. Chèn toàn bộ kế hoạch trả nợ (loan_schedules)
        sched_rows = [
            (
                loan_id,
                item.installment_no,
                item.due_date,
                item.principal_due,
                item.interest_due,
                0.00,
                0.00,
                0.00,
                0.00,
                "UNPAID",
            )
            for item in schedule_items
        ]
        execute_values(
            cur,
            """
            INSERT INTO public.loan_schedules (
                loan_id, installment_no, due_date, principal_due, interest_due,
                penalty_due, principal_paid, interest_paid, penalty_paid, status
            ) VALUES %s;
            """,
            sched_rows,
        )

        # 13. Chèn tài sản đảm bảo (collaterals) nếu sản phẩm yêu cầu
        if requires_collateral and collateral_value:
            col_type = rng.choice(COLLATERAL_TYPES_BY_CATEGORY.get(loan_category, ("REAL_ESTATE",)))
            col_code = f"COL-{loan_id:08d}"
            cur.execute(
                """
                INSERT INTO public.collaterals (
                    collateral_code, loan_id, owner_customer_id, collateral_type,
                    province_code, appraised_value, max_ltv_ratio, nhnn_deduction_rate,
                    last_valuation_business_date, status
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, 50.00, %s, 'PLEDGED');
                """,
                (
                    col_code,
                    loan_id,
                    customer_id,
                    col_type,
                    province_code,
                    collateral_value,
                    collateral_ltv,
                    business_date,
                ),
            )

        return application_id, loan_id, "DISBURSED"

