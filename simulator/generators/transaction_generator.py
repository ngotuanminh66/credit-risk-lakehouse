"""
Module sinh dữ liệu Giao dịch Tài khoản CASA & Thu nợ Khoản vay (Transaction Generator):
- Trả lương hàng tháng (SALARY_CREDIT) & Nạp tiền mặt (CASH_DEPOSIT)
- Trích thu nợ tự động / chủ động (LOAN_REPAYMENT_DEBIT + phân bổ Phạt -> Lãi -> Gốc)
- Xử lý hành vi khách hàng (GOOD, OCCASIONAL_LATE, STRUGGLING, DEFAULTER) & hàng đợi trả trễ
- Bút toán đảo (REVERSAL trên cả account_transactions và loan_repayments)
- Tất toán sớm (EARLY_SETTLEMENT với schedule_id = NULL)
"""

import random
from datetime import date, timedelta
from typing import List
from simulator.config import settings
from simulator.core.db import atomic_tx
from simulator.core.money import round_vnd
from simulator.core.refno import make_txn_ref
from simulator.services.allocation_service import ScheduleState, allocate_repayment
from simulator.services.eod_service import sync_single_loan_dpd_and_customer_group


def credit_monthly_salaries(conn, business_date: date) -> int:
    """
    Ghi Có lương hàng tháng (SALARY_CREDIT) cho các khách hàng có payday_of_month == ngày hiện tại.
    Khách hàng DEFAULTER ngừng nhận lương để mô phỏng mất khả năng thanh toán tự nhiên.
    """
    if not (1 <= business_date.day <= 28):
        return 0

    with atomic_tx(conn) as cur:
        cur.execute(
            """
            WITH eligible_accounts AS (
                SELECT
                    a.account_id,
                    a.balance,
                    ce.monthly_income,
                    cb.behavior_profile
                FROM public.accounts a
                JOIN sim_internal.customer_behavior cb ON cb.customer_id = a.customer_id
                JOIN public.customer_employment ce
                  ON ce.customer_id = a.customer_id AND ce.is_current = TRUE
                WHERE a.status = 'ACTIVE'
                  AND cb.payday_of_month = %s
                  AND cb.behavior_profile <> 'DEFAULTER'
                  AND ce.monthly_income > 0
                  AND NOT EXISTS (
                      SELECT 1
                      FROM public.account_transactions at
                      WHERE at.txn_ref_no = 'SAL-' || a.account_id || '-' || TO_CHAR(%s::date, 'YYYYMMDD')
                  )
                ORDER BY a.account_id
                FOR UPDATE OF a
            ),
            computed_credit AS (
                SELECT
                    account_id,
                    CASE
                        WHEN behavior_profile = 'STRUGGLING' THEN ROUND(monthly_income * 0.45, 0)
                        ELSE monthly_income
                    END AS salary_amount,
                    balance + CASE
                        WHEN behavior_profile = 'STRUGGLING' THEN ROUND(monthly_income * 0.45, 0)
                        ELSE monthly_income
                    END AS new_balance
                FROM eligible_accounts
            ),
            updated_accts AS (
                UPDATE public.accounts a
                SET balance = cc.new_balance,
                    updated_at = CURRENT_TIMESTAMP
                FROM computed_credit cc
                WHERE a.account_id = cc.account_id
                RETURNING a.account_id, cc.salary_amount, a.balance AS balance_after
            )
            INSERT INTO public.account_transactions (
                txn_ref_no, account_id, related_loan_id, business_date,
                txn_type, reversal_of_txn_id, amount, balance_after,
                channel, narrative
            )
            SELECT
                'SAL-' || ua.account_id || '-' || TO_CHAR(%s::date, 'YYYYMMDD'),
                ua.account_id,
                NULL,
                %s::date,
                'SALARY_CREDIT',
                NULL,
                ua.salary_amount,
                ua.balance_after,
                'CORE_SYSTEM',
                'Chi trả lương hàng tháng qua tài khoản'
            FROM updated_accts ua
            ON CONFLICT (txn_ref_no) DO NOTHING;
            """,
            (business_date.day, business_date, business_date, business_date),
        )
        return cur.rowcount


def generate_intraday_casa_deposits_batch(
    conn,
    count: int,
    business_date: date,
    rng: random.Random,
) -> int:
    """
    Sinh hàng loạt `count` giao dịch nạp tiền / nhận chuyển khoản NAPAS 247 / Mobile Banking
    vào các tài khoản CASA đang hoạt động trong ngày.
    Vừa tạo lưu lượng giao dịch thực tế trên bảng lớn nhất (account_transactions),
    vừa bổ sung số dư cho tài khoản trước các kỳ trích thu nợ tự động.
    Đảm bảo tuyệt đối Bất biến #1 (accounts.balance == balance_after mới nhất).
    """
    if count <= 0:
        return 0

    channel = rng.choice(["NAPAS_247", "MOBILE_BANKING", "BRANCH_COUNTER"])
    amount_multiplier = rng.randint(5, 35) * 100_000  # 500k - 3.5M VND

    with atomic_tx(conn) as cur:
        cur.execute("SELECT COALESCE(MAX(txn_id), 0) FROM public.account_transactions;")
        base_txn_seq = int(cur.fetchone()[0])

        cur.execute(
            """
            WITH picked_accounts AS (
                SELECT a.account_id, a.balance
                FROM public.accounts a
                JOIN sim_internal.customer_behavior cb ON cb.customer_id = a.customer_id
                WHERE a.status = 'ACTIVE'
                  AND cb.behavior_profile <> 'DEFAULTER'
                ORDER BY RANDOM()
                LIMIT %s
                FOR UPDATE OF a
            ),
            numbered AS (
                SELECT
                    account_id,
                    ROW_NUMBER() OVER (ORDER BY account_id) AS rn,
                    ((account_id %% 9) + 1) * %s::numeric(18,2) AS deposit_amt,
                    balance + (((account_id %% 9) + 1) * %s::numeric(18,2)) AS new_balance
                FROM picked_accounts
            ),
            updated AS (
                UPDATE public.accounts a
                SET balance = n.new_balance,
                    updated_at = CURRENT_TIMESTAMP
                FROM numbered n
                WHERE a.account_id = n.account_id
                RETURNING a.account_id, n.rn, n.deposit_amt, a.balance AS balance_after
            )
            INSERT INTO public.account_transactions (
                txn_ref_no, account_id, related_loan_id, business_date,
                txn_type, reversal_of_txn_id, amount, balance_after,
                channel, narrative
            )
            SELECT
                'INT-' || u.account_id || '-' || TO_CHAR(%s::date, 'YYYYMMDD') || '-' || (%s + u.rn),
                u.account_id,
                NULL,
                %s::date,
                'CASH_DEPOSIT',
                NULL,
                u.deposit_amt,
                u.balance_after,
                %s,
                'Nhận tiền chuyển khoản / nộp tiền vào tài khoản CASA'
            FROM updated u;
            """,
            (count, amount_multiplier, amount_multiplier, business_date, base_txn_seq, business_date, channel),
        )
        return cur.rowcount


def execute_loan_repayment(
    conn,
    loan_id: int,
    payment_amount: int,
    business_date: date,
    channel: str = "AUTO_DEBIT_COB",
    payment_channel: str = "AUTO_DEBIT",
    top_up_if_short: bool = False,
) -> bool:
    """
    Thực hiện 1 giao dịch trả nợ khoản vay nguyên tử:
    1. Khóa dòng tài khoản CASA (FOR UPDATE) trước, sau đó khóa hợp đồng và lịch trả nợ.
    2. Kiểm tra số dư (nếu thiếu và không top-up -> trích nợ tự động thất bại).
    3. Trừ tiền CASA, ghi account_transactions (LOAN_REPAYMENT_DEBIT, số âm).
    4. Phân bổ tiền theo thứ tự: kỳ cũ nhất -> Phạt -> Lãi -> Gốc.
    5. Ghi các dòng loan_repayments, cập nhật loan_schedules và loan_contracts.outstanding_principal.
    6. Nếu tất cả các kỳ đã PAID -> chuyển hợp đồng sang CLOSED & giải chấp TSĐB.
    """
    if payment_amount <= 0:
        return False

    with atomic_tx(conn) as cur:
        cur.execute(
            "SELECT repayment_account_id, customer_id FROM public.loan_contracts WHERE loan_id = %s;",
            (loan_id,),
        )
        row = cur.fetchone()
        if not row:
            return False
        repayment_account_id, customer_id = int(row[0]), int(row[1])

        # Thứ tự khóa cố định: 1. accounts -> 2. loan_contracts -> 3. loan_schedules
        cur.execute(
            "SELECT account_id, balance FROM public.accounts WHERE account_id = %s FOR UPDATE;",
            (repayment_account_id,),
        )
        acct_row = cur.fetchone()
        if not acct_row:
            return False
        current_balance = round_vnd(acct_row[1])

        cur.execute(
            """
            SELECT loan_id, contract_no, outstanding_principal, status
            FROM public.loan_contracts
            WHERE loan_id = %s
            FOR UPDATE;
            """,
            (loan_id,),
        )
        lc_row = cur.fetchone()
        if not lc_row or lc_row[3] not in ("ACTIVE", "OVERDUE", "RESTRUCTURED"):
            return False
        _, contract_no, outstanding_principal_dec, _ = lc_row
        outstanding_principal = round_vnd(outstanding_principal_dec)

        cur.execute(
            """
            SELECT
                schedule_id, installment_no, due_date,
                principal_due, interest_due, penalty_due,
                principal_paid, interest_paid, penalty_paid, status
            FROM public.loan_schedules
            WHERE loan_id = %s
              AND status <> 'PAID'
            ORDER BY installment_no
            FOR UPDATE;
            """,
            (loan_id,),
        )
        sched_rows = cur.fetchall()
        if not sched_rows:
            return False

        schedule_states: List[ScheduleState] = []
        due_date_by_sched = {}
        for s in sched_rows:
            sid = int(s[0])
            due_date_by_sched[sid] = s[2]
            schedule_states.append(
                ScheduleState(
                    schedule_id=sid,
                    installment_no=int(s[1]),
                    principal_due=round_vnd(s[3]),
                    interest_due=round_vnd(s[4]),
                    penalty_due=round_vnd(s[5]),
                    principal_paid=round_vnd(s[6]),
                    interest_paid=round_vnd(s[7]),
                    penalty_paid=round_vnd(s[8]),
                    status=s[9],
                )
            )

        alloc_res = allocate_repayment(payment_amount, schedule_states)
        actual_pay = alloc_res.total_allocated
        if actual_pay <= 0 or not alloc_res.allocations:
            return False

        # Nếu khách chủ động nộp tiền mặt trả nợ quá hạn mà tài khoản thiếu số dư thì nạp bù trước
        if current_balance < actual_pay:
            if not top_up_if_short:
                return False
            top_up_amount = actual_pay - current_balance + 500_000
            current_balance += top_up_amount
            cur.execute("SELECT COALESCE(MAX(txn_id), 0) + 1 FROM public.account_transactions;")
            topup_seq = int(cur.fetchone()[0])
            topup_ref = make_txn_ref("DEP", repayment_account_id, business_date, topup_seq, 1)
            cur.execute(
                """
                INSERT INTO public.account_transactions (
                    txn_ref_no, account_id, related_loan_id, business_date,
                    txn_type, reversal_of_txn_id, amount, balance_after,
                    channel, narrative
                )
                VALUES (%s, %s, %s, %s, 'CASH_DEPOSIT', NULL, %s, %s, 'NAPAS_247', %s);
                """,
                (
                    topup_ref,
                    repayment_account_id,
                    loan_id,
                    business_date,
                    top_up_amount,
                    current_balance,
                    f"Nạp tiền thanh toán khoản vay {contract_no}",
                ),
            )

        # Trừ số dư tài khoản CASA
        new_balance = current_balance - actual_pay
        cur.execute("SELECT COALESCE(MAX(txn_id), 0) + 1 FROM public.account_transactions;")
        next_txn_seq = int(cur.fetchone()[0])
        acct_txn_ref = make_txn_ref("LRD", loan_id, business_date, next_txn_seq, 1)

        cur.execute(
            """
            INSERT INTO public.account_transactions (
                txn_ref_no, account_id, related_loan_id, business_date,
                txn_type, reversal_of_txn_id, amount, balance_after,
                channel, narrative
            )
            VALUES (%s, %s, %s, %s, 'LOAN_REPAYMENT_DEBIT', NULL, %s, %s, %s, %s)
            RETURNING txn_id;
            """,
            (
                acct_txn_ref,
                repayment_account_id,
                loan_id,
                business_date,
                -actual_pay,
                new_balance,
                channel,
                f"Thu nợ hợp đồng {contract_no}",
            ),
        )
        account_txn_id = int(cur.fetchone()[0])

        cur.execute(
            "UPDATE public.accounts SET balance = %s, updated_at = CURRENT_TIMESTAMP WHERE account_id = %s;",
            (new_balance, repayment_account_id),
        )

        # Ghi nhận từng dòng phân bổ vào loan_repayments & cập nhật loan_schedules
        for alloc in alloc_res.allocations:
            sched_due = due_date_by_sched[alloc.schedule_id]
            rep_type = "OVERDUE_SETTLEMENT" if sched_due < business_date else "SCHEDULED_PAYMENT"
            rep_ref = make_txn_ref("RPS", loan_id, business_date, alloc.schedule_id, next_txn_seq)

            cur.execute(
                """
                INSERT INTO public.loan_repayments (
                    txn_ref_no, loan_id, schedule_id, account_txn_id,
                    business_date, txn_type, reversal_of_id,
                    principal_amount, interest_amount, penalty_amount,
                    amount, payment_channel
                )
                VALUES (%s, %s, %s, %s, %s, %s, NULL, %s, %s, %s, %s, %s);
                """,
                (
                    rep_ref,
                    loan_id,
                    alloc.schedule_id,
                    account_txn_id,
                    business_date,
                    rep_type,
                    alloc.principal_amount,
                    alloc.interest_amount,
                    alloc.penalty_amount,
                    alloc.amount,
                    payment_channel,
                ),
            )

            # Nếu kỳ chưa trả hết mà đã quá hạn thì giữ trạng thái OVERDUE
            final_sched_status = alloc.new_status
            if final_sched_status == "PARTIAL" and sched_due < business_date:
                final_sched_status = "OVERDUE"

            cur.execute(
                """
                UPDATE public.loan_schedules
                SET principal_paid = %s,
                    interest_paid = %s,
                    penalty_paid = %s,
                    status = %s,
                    paid_business_date = CASE WHEN %s = 'PAID' THEN %s ELSE paid_business_date END,
                    updated_at = CURRENT_TIMESTAMP
                WHERE schedule_id = %s;
                """,
                (
                    alloc.new_principal_paid,
                    alloc.new_interest_paid,
                    alloc.new_penalty_paid,
                    final_sched_status,
                    final_sched_status,
                    business_date,
                    alloc.schedule_id,
                ),
            )

        # Cập nhật dư nợ gốc của hợp đồng
        new_outstanding = max(0, outstanding_principal - alloc_res.total_principal_allocated)
        cur.execute(
            "SELECT COUNT(*) FROM public.loan_schedules WHERE loan_id = %s AND status <> 'PAID';",
            (loan_id,),
        )
        unpaid_count = int(cur.fetchone()[0])
        is_closed = unpaid_count == 0 and new_outstanding == 0

        cur.execute(
            """
            UPDATE public.loan_contracts
            SET outstanding_principal = %s,
                status = CASE WHEN %s THEN 'CLOSED' ELSE status END,
                updated_at = CURRENT_TIMESTAMP
            WHERE loan_id = %s;
            """,
            (new_outstanding, is_closed, loan_id),
        )

        if is_closed:
            cur.execute(
                """
                UPDATE public.collaterals
                SET status = 'RELEASED',
                    updated_at = CURRENT_TIMESTAMP
                WHERE loan_id = %s AND status = 'PLEDGED';
                """,
                (loan_id,),
            )

        sync_single_loan_dpd_and_customer_group(cur, loan_id, customer_id, business_date)
        return True


def execute_repayment_reversal(
    conn,
    orig_account_txn_id: int,
    business_date: date,
) -> bool:
    """
    Thực hiện Bút toán đảo (REVERSAL) cho 1 giao dịch trả nợ gốc:
    1. Không sửa dòng gốc; chèn dòng REVERSAL ngược dấu vào account_transactions và hoàn số dư CASA.
    2. Chèn các dòng REVERSAL (thành phần âm, reversal_of_id trỏ về dòng gốc) vào loan_repayments.
    3. Hoàn lại các cột *_paid của kỳ và outstanding_principal của hợp đồng.
    4. Khôi phục trạng thái kỳ (UNPAID, PARTIAL hoặc OVERDUE) và đồng bộ lại DPD / nhóm nợ.
    """
    with atomic_tx(conn) as cur:
        cur.execute(
            """
            SELECT account_id, related_loan_id, amount, txn_type
            FROM public.account_transactions
            WHERE txn_id = %s;
            """,
            (orig_account_txn_id,),
        )
        orig_txn = cur.fetchone()
        if not orig_txn or orig_txn[3] != "LOAN_REPAYMENT_DEBIT" or not orig_txn[1]:
            return False

        account_id, loan_id, orig_amount_dec, _ = orig_txn
        orig_amount = round_vnd(orig_amount_dec)  # Số âm trên account_transactions

        # Kiểm tra giao dịch này đã bị đảo chưa hoặc có phải EARLY_SETTLEMENT không
        cur.execute(
            "SELECT 1 FROM public.account_transactions WHERE reversal_of_txn_id = %s;",
            (orig_account_txn_id,),
        )
        if cur.fetchone():
            return False

        cur.execute(
            """
            SELECT repayment_id, schedule_id, principal_amount, interest_amount, penalty_amount, amount, txn_type
            FROM public.loan_repayments
            WHERE account_txn_id = %s
            ORDER BY repayment_id;
            """,
            (orig_account_txn_id,),
        )
        rep_rows = cur.fetchall()
        if not rep_rows:
            return False
        if any(r[6] in ("REVERSAL", "EARLY_SETTLEMENT") or r[1] is None for r in rep_rows):
            return False

        # Khóa theo thứ tự: 1. accounts -> 2. loan_contracts -> 3. loan_schedules
        cur.execute(
            "SELECT account_id, balance FROM public.accounts WHERE account_id = %s FOR UPDATE;",
            (account_id,),
        )
        current_balance = round_vnd(cur.fetchone()[1])

        cur.execute(
            "SELECT loan_id, customer_id, outstanding_principal FROM public.loan_contracts WHERE loan_id = %s FOR UPDATE;",
            (loan_id,),
        )
        _, customer_id, out_prin_dec = cur.fetchone()
        outstanding_principal = round_vnd(out_prin_dec)

        sched_ids = [int(r[1]) for r in rep_rows]
        cur.execute(
            """
            SELECT schedule_id, due_date, principal_paid, interest_paid, penalty_paid
            FROM public.loan_schedules
            WHERE schedule_id = ANY(%s)
            ORDER BY installment_no
            FOR UPDATE;
            """,
            (sched_ids,),
        )
        sched_map = {
            int(s[0]): {
                "due_date": s[1],
                "principal_paid": round_vnd(s[2]),
                "interest_paid": round_vnd(s[3]),
                "penalty_paid": round_vnd(s[4]),
            }
            for s in cur.fetchall()
        }

        # 1. Chèn dòng REVERSAL trên account_transactions (số dương hoàn lại số dư CASA)
        reversal_credit = -orig_amount
        new_balance = current_balance + reversal_credit
        rev_acct_ref = make_txn_ref("RVA", account_id, business_date, orig_account_txn_id, 1)

        cur.execute(
            """
            INSERT INTO public.account_transactions (
                txn_ref_no, account_id, related_loan_id, business_date,
                txn_type, reversal_of_txn_id, amount, balance_after,
                channel, narrative
            )
            VALUES (%s, %s, %s, %s, 'REVERSAL', %s, %s, %s, 'CORE_SYSTEM', %s)
            RETURNING txn_id;
            """,
            (
                rev_acct_ref,
                account_id,
                loan_id,
                business_date,
                orig_account_txn_id,
                reversal_credit,
                new_balance,
                f"Bút toán đảo giao dịch thu nợ #{orig_account_txn_id}",
            ),
        )
        rev_acct_txn_id = int(cur.fetchone()[0])

        cur.execute(
            "UPDATE public.accounts SET balance = %s, updated_at = CURRENT_TIMESTAMP WHERE account_id = %s;",
            (new_balance, account_id),
        )

        # 2. Chèn các dòng REVERSAL trên loan_repayments & hoàn lại *_paid trên loan_schedules
        total_prin_reverted = 0
        for r in rep_rows:
            orig_rep_id = int(r[0])
            sid = int(r[1])
            p_amt = round_vnd(r[2])
            i_amt = round_vnd(r[3])
            pen_amt = round_vnd(r[4])
            tot_amt = round_vnd(r[5])

            rev_rep_ref = make_txn_ref("RVR", loan_id, business_date, orig_rep_id, 1)
            cur.execute(
                """
                INSERT INTO public.loan_repayments (
                    txn_ref_no, loan_id, schedule_id, account_txn_id,
                    business_date, txn_type, reversal_of_id,
                    principal_amount, interest_amount, penalty_amount,
                    amount, payment_channel
                )
                VALUES (%s, %s, %s, %s, %s, 'REVERSAL', %s, %s, %s, %s, %s, 'CORE_ADJUSTMENT');
                """,
                (
                    rev_rep_ref,
                    loan_id,
                    sid,
                    rev_acct_txn_id,
                    business_date,
                    orig_rep_id,
                    -p_amt,
                    -i_amt,
                    -pen_amt,
                    -tot_amt,
                ),
            )

            s_info = sched_map[sid]
            new_p_paid = max(0, s_info["principal_paid"] - p_amt)
            new_i_paid = max(0, s_info["interest_paid"] - i_amt)
            new_pen_paid = max(0, s_info["penalty_paid"] - pen_amt)
            s_info["principal_paid"] = new_p_paid
            s_info["interest_paid"] = new_i_paid
            s_info["penalty_paid"] = new_pen_paid

            if s_info["due_date"] < business_date:
                reverted_status = "OVERDUE"
            elif (new_p_paid + new_i_paid + new_pen_paid) > 0:
                reverted_status = "PARTIAL"
            else:
                reverted_status = "UNPAID"

            cur.execute(
                """
                UPDATE public.loan_schedules
                SET principal_paid = %s,
                    interest_paid = %s,
                    penalty_paid = %s,
                    status = %s,
                    paid_business_date = NULL,
                    updated_at = CURRENT_TIMESTAMP
                WHERE schedule_id = %s;
                """,
                (new_p_paid, new_i_paid, new_pen_paid, reverted_status, sid),
            )
            total_prin_reverted += p_amt

        # 3. Cộng trả lại dư nợ gốc trên loan_contracts & khôi phục trạng thái mở
        new_outstanding = outstanding_principal + total_prin_reverted
        cur.execute(
            """
            UPDATE public.loan_contracts
            SET outstanding_principal = %s,
                status = CASE WHEN status = 'CLOSED' THEN 'ACTIVE' ELSE status END,
                updated_at = CURRENT_TIMESTAMP
            WHERE loan_id = %s;
            """,
            (new_outstanding, loan_id),
        )

        sync_single_loan_dpd_and_customer_group(cur, loan_id, int(customer_id), business_date)
        return True


def execute_early_settlement(
    conn,
    loan_id: int,
    business_date: date,
) -> bool:
    """
    Thực hiện Tất toán sớm (EARLY_SETTLEMENT) toàn bộ hợp đồng đang trong hạn:
    - Khách trả toàn bộ dư nợ gốc còn lại + lãi kỳ hiện tại tính theo ngày.
    - Ghi 1 dòng loan_repayments loại EARLY_SETTLEMENT với schedule_id = NULL.
    - Đánh dấu các kỳ tương lai là đã tất toán (PAID, giữ *_paid = 0 để khớp bất biến #4).
    - Đóng hợp đồng (CLOSED) và giải chấp TSĐB (RELEASED).
    """
    with atomic_tx(conn) as cur:
        cur.execute(
            "SELECT repayment_account_id, customer_id FROM public.loan_contracts WHERE loan_id = %s;",
            (loan_id,),
        )
        row = cur.fetchone()
        if not row:
            return False
        repayment_account_id, customer_id = int(row[0]), int(row[1])

        # Khóa theo thứ tự: 1. accounts -> 2. loan_contracts -> 3. loan_schedules
        cur.execute(
            "SELECT account_id, balance FROM public.accounts WHERE account_id = %s FOR UPDATE;",
            (repayment_account_id,),
        )
        current_balance = round_vnd(cur.fetchone()[1])

        cur.execute(
            """
            SELECT loan_id, contract_no, outstanding_principal, annual_interest_rate, days_past_due, status
            FROM public.loan_contracts
            WHERE loan_id = %s
            FOR UPDATE;
            """,
            (loan_id,),
        )
        lc = cur.fetchone()
        if not lc or lc[5] != "ACTIVE" or int(lc[4]) > 0:
            return False

        _, contract_no, out_prin_dec, annual_rate_dec, _, _ = lc
        outstanding_principal = round_vnd(out_prin_dec)
        if outstanding_principal <= 0:
            return False

        # Đảm bảo mọi kỳ quá khứ/đến hạn đã PAID và các kỳ tương lai chưa trả lẻ (principal_paid = 0)
        cur.execute(
            """
            SELECT schedule_id, due_date, principal_paid, interest_paid, penalty_paid, status
            FROM public.loan_schedules
            WHERE loan_id = %s
            ORDER BY installment_no
            FOR UPDATE;
            """,
            (loan_id,),
        )
        schedules = cur.fetchall()
        unpaid_future = [s for s in schedules if s[5] != "PAID"]
        if not unpaid_future:
            return False
        if any(
            s[1] <= business_date or round_vnd(s[2]) > 0 or round_vnd(s[3]) > 0 or round_vnd(s[4]) > 0
            for s in unpaid_future
        ):
            return False

        # Lãi kỳ hiện tại tính theo số ngày thực tế (giả định 15 ngày giữa kỳ)
        pro_rata_interest = max(
            10_000,
            round_vnd(outstanding_principal * (float(annual_rate_dec) / 100.0) * 15.0 / 365.0),
        )
        settlement_amount = outstanding_principal + pro_rata_interest

        # Nạp tiền vào tài khoản CASA nếu số dư hiện tại chưa đủ tất toán toàn bộ gốc
        if current_balance < settlement_amount:
            top_up = settlement_amount - current_balance + 1_000_000
            current_balance += top_up
            cur.execute("SELECT COALESCE(MAX(txn_id), 0) + 1 FROM public.account_transactions;")
            dep_seq = int(cur.fetchone()[0])
            dep_ref = make_txn_ref("ESD", repayment_account_id, business_date, dep_seq, 1)
            cur.execute(
                """
                INSERT INTO public.account_transactions (
                    txn_ref_no, account_id, related_loan_id, business_date,
                    txn_type, reversal_of_txn_id, amount, balance_after,
                    channel, narrative
                )
                VALUES (%s, %s, %s, %s, 'CASH_DEPOSIT', NULL, %s, %s, 'BRANCH_COUNTER', %s);
                """,
                (
                    dep_ref,
                    repayment_account_id,
                    loan_id,
                    business_date,
                    top_up,
                    current_balance,
                    f"Nộp tiền mặt tất toán sớm hợp đồng {contract_no}",
                ),
            )

        new_balance = current_balance - settlement_amount
        cur.execute("SELECT COALESCE(MAX(txn_id), 0) + 1 FROM public.account_transactions;")
        est_seq = int(cur.fetchone()[0])
        est_acct_ref = make_txn_ref("EST", loan_id, business_date, est_seq, 1)

        cur.execute(
            """
            INSERT INTO public.account_transactions (
                txn_ref_no, account_id, related_loan_id, business_date,
                txn_type, reversal_of_txn_id, amount, balance_after,
                channel, narrative
            )
            VALUES (%s, %s, %s, %s, 'LOAN_REPAYMENT_DEBIT', NULL, %s, %s, 'BRANCH_COUNTER', %s)
            RETURNING txn_id;
            """,
            (
                est_acct_ref,
                repayment_account_id,
                loan_id,
                business_date,
                -settlement_amount,
                new_balance,
                f"Tất toán sớm toàn bộ hợp đồng {contract_no}",
            ),
        )
        account_txn_id = int(cur.fetchone()[0])

        cur.execute(
            "UPDATE public.accounts SET balance = %s, updated_at = CURRENT_TIMESTAMP WHERE account_id = %s;",
            (new_balance, repayment_account_id),
        )

        # Chèn dòng EARLY_SETTLEMENT với schedule_id = NULL
        est_rep_ref = make_txn_ref("ESR", loan_id, business_date, est_seq, 1)
        cur.execute(
            """
            INSERT INTO public.loan_repayments (
                txn_ref_no, loan_id, schedule_id, account_txn_id,
                business_date, txn_type, reversal_of_id,
                principal_amount, interest_amount, penalty_amount,
                amount, payment_channel
            )
            VALUES (%s, %s, NULL, %s, %s, 'EARLY_SETTLEMENT', NULL, %s, %s, 0.00, %s, 'BRANCH_COUNTER');
            """,
            (
                est_rep_ref,
                loan_id,
                account_txn_id,
                business_date,
                outstanding_principal,
                pro_rata_interest,
                settlement_amount,
            ),
        )

        # Đánh dấu các kỳ tương lai là PAID
        cur.execute(
            """
            UPDATE public.loan_schedules
            SET status = 'PAID',
                paid_business_date = %s,
                updated_at = CURRENT_TIMESTAMP
            WHERE loan_id = %s AND status <> 'PAID';
            """,
            (business_date, loan_id),
        )

        # Đóng hợp đồng & giải chấp TSĐB
        cur.execute(
            """
            UPDATE public.loan_contracts
            SET outstanding_principal = 0.00,
                days_past_due = 0,
                debt_group = 1,
                status = 'CLOSED',
                updated_at = CURRENT_TIMESTAMP
            WHERE loan_id = %s;
            """,
            (loan_id,),
        )

        cur.execute(
            """
            UPDATE public.collaterals
            SET status = 'RELEASED',
                updated_at = CURRENT_TIMESTAMP
            WHERE loan_id = %s AND status = 'PLEDGED';
            """,
            (loan_id,),
        )

        sync_single_loan_dpd_and_customer_group(cur, loan_id, customer_id, business_date)
        return True


def process_daily_repayments_and_events(
    conn,
    business_date: date,
    rng: random.Random,
) -> dict:
    """
    Xử lý toàn bộ hoạt động trả nợ trong ngày nghiệp vụ:
    1. Đánh giá các kỳ đến hạn hôm nay (due_date == business_date) theo hồ sơ hành vi khách hàng:
       - GOOD: 97% trả đúng hạn, 3% trễ 1-5 ngày.
       - OCCASIONAL_LATE: 75% trả đúng hạn, 25% trễ 3-20 ngày (luôn trả bù).
       - STRUGGLING: 40% trả đúng hạn, 40% trễ 10-60 ngày, 20% bỏ kỳ.
       - DEFAULTER: Trả vài kỳ đầu (<= default_after_installment) rồi ngừng hẳn.
    2. Thực thi các sự kiện trả trễ đã đến ngày hẹn trong sim_internal.scheduled_events.
    3. Sinh ngẫu nhiên một số giao dịch Tất toán sớm (EARLY_SETTLEMENT) và Bút toán đảo (REVERSAL).
    """
    stats = {
        "on_time_paid": 0,
        "delayed_scheduled": 0,
        "delayed_paid": 0,
        "early_settled": 0,
        "reversed": 0,
    }

    # 1. Lấy danh sách các kỳ đến hạn hôm nay
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                ls.schedule_id,
                ls.loan_id,
                ls.installment_no,
                (ls.principal_due - ls.principal_paid)
                  + (ls.interest_due - ls.interest_paid)
                  + (ls.penalty_due - ls.penalty_paid) AS amount_due,
                cb.behavior_profile,
                cb.default_after_installment
            FROM public.loan_schedules ls
            JOIN public.loan_contracts lc ON lc.loan_id = ls.loan_id
            JOIN sim_internal.customer_behavior cb ON cb.customer_id = lc.customer_id
            WHERE ls.due_date = %s
              AND ls.status <> 'PAID'
              AND lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
              AND NOT EXISTS (
                  SELECT 1
                  FROM sim_internal.scheduled_events se
                  WHERE se.schedule_id = ls.schedule_id
              )
            ORDER BY ls.loan_id, ls.installment_no;
            """,
            (business_date,),
        )
        due_today = cur.fetchall()

    delayed_to_insert = []
    for sched_id, loan_id, inst_no, amt_due_dec, profile, default_after in due_today:
        amt_due = round_vnd(amt_due_dec)
        if amt_due <= 0:
            continue

        r = rng.random()
        pay_today = False
        delay_days = 0

        if profile == "GOOD":
            if r < 0.97:
                pay_today = True
            else:
                delay_days = rng.randint(1, 5)
        elif profile == "OCCASIONAL_LATE":
            if r < 0.75:
                pay_today = True
            else:
                delay_days = rng.randint(3, 20)
        elif profile == "STRUGGLING":
            if r < 0.40:
                pay_today = True
            elif r < 0.80:
                delay_days = rng.randint(10, 60)
            else:
                # 20% bỏ kỳ (hoặc chỉ trả bù rất muộn sau 95-190 ngày để tạo nợ nhóm 3, 4)
                if rng.random() < 0.35:
                    delay_days = rng.randint(95, 200)
        else:  # DEFAULTER
            cutoff = 1 if default_after is None else int(default_after)
            if inst_no <= cutoff:
                pay_today = True
            # Sau kỳ cutoff thì ngừng trả hẳn -> tự động trôi sang nhóm 3, 4, 5

        if pay_today:
            # Nếu khách GOOD hoặc OCCASIONAL_LATE trả đúng hạn, cho phép nạp bù nếu tài khoản thiếu nhẹ
            top_up = profile in ("GOOD", "OCCASIONAL_LATE")
            if execute_loan_repayment(
                conn,
                int(loan_id),
                amt_due,
                business_date,
                channel="AUTO_DEBIT_COB",
                payment_channel="AUTO_DEBIT",
                top_up_if_short=top_up,
            ):
                stats["on_time_paid"] += 1
        elif delay_days > 0:
            target_dt = business_date + timedelta(days=delay_days)
            delayed_to_insert.append((target_dt, "DELAYED_REPAYMENT", int(loan_id), int(sched_id)))

    if delayed_to_insert:
        with atomic_tx(conn) as cur:
            from psycopg2.extras import execute_values
            execute_values(
                cur,
                """
                INSERT INTO sim_internal.scheduled_events (
                    due_business_date, event_type, loan_id, schedule_id, status
                ) VALUES %s;
                """,
                [(d, et, lid, sid, "PENDING") for d, et, lid, sid in delayed_to_insert],
            )
            stats["delayed_scheduled"] += len(delayed_to_insert)

    # 2. Thực thi các khoản trả nợ trễ hạn đã đến ngày hẹn hôm nay
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                se.event_id,
                se.loan_id,
                COALESCE(
                    (
                        SELECT SUM(
                            (ls.principal_due - ls.principal_paid)
                            + (ls.interest_due - ls.interest_paid)
                            + (ls.penalty_due - ls.penalty_paid)
                        )
                        FROM public.loan_schedules ls
                        WHERE ls.loan_id = se.loan_id
                          AND ls.status <> 'PAID'
                          AND ls.due_date <= %s
                    ),
                    0
                ) AS total_overdue_due
            FROM sim_internal.scheduled_events se
            WHERE se.due_business_date <= %s
              AND se.status = 'PENDING'
              AND se.event_type = 'DELAYED_REPAYMENT'
            ORDER BY se.event_id;
            """,
            (business_date, business_date),
        )
        pending_events = cur.fetchall()

    processed_event_ids = []
    for event_id, loan_id, total_overdue_dec in pending_events:
        total_overdue = round_vnd(total_overdue_dec)
        if total_overdue > 0:
            # 15% trường hợp trả một phần (PARTIAL), 85% trả hết toàn bộ số quá hạn
            pay_amt = (
                round_vnd(total_overdue * rng.uniform(0.4, 0.8))
                if rng.random() < 0.15
                else total_overdue
            )
            if execute_loan_repayment(
                conn,
                int(loan_id),
                pay_amt,
                business_date,
                channel="MOBILE_BANKING",
                payment_channel="MOBILE_BANKING",
                top_up_if_short=True,
            ):
                stats["delayed_paid"] += 1
        processed_event_ids.append(int(event_id))

    if processed_event_ids:
        with atomic_tx(conn) as cur:
            cur.execute(
                """
                UPDATE sim_internal.scheduled_events
                SET status = 'PROCESSED',
                    updated_at = CURRENT_TIMESTAMP
                WHERE event_id = ANY(%s);
                """,
                (processed_event_ids,),
            )

    # 3. Xác suất phát sinh Tất toán sớm (EARLY_SETTLEMENT) trên các hợp đồng ACTIVE đã trả ít nhất 2 kỳ
    if rng.random() < 0.35:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT lc.loan_id
                FROM public.loan_contracts lc
                WHERE lc.status = 'ACTIVE'
                  AND lc.days_past_due = 0
                  AND lc.outstanding_principal > 0
                  AND (
                      SELECT COUNT(*)
                      FROM public.loan_schedules ls
                      WHERE ls.loan_id = lc.loan_id AND ls.status = 'PAID'
                  ) >= 2
                  AND NOT EXISTS (
                      SELECT 1
                      FROM public.loan_schedules ls2
                      WHERE ls2.loan_id = lc.loan_id
                        AND ls2.status <> 'PAID'
                        AND (ls2.due_date <= %s OR ls2.principal_paid > 0 OR ls2.interest_paid > 0 OR ls2.penalty_paid > 0)
                  )
                ORDER BY lc.loan_id
                LIMIT 5;
                """,
                (business_date,),
            )
            candidates = [int(r[0]) for r in cur.fetchall()]
        if candidates:
            chosen_loan = rng.choice(candidates)
            if execute_early_settlement(conn, chosen_loan, business_date):
                stats["early_settled"] += 1

    # 4. Đảm bảo mỗi ngày nghiệp vụ đều tự động phát sinh Bút toán đảo (REVERSAL) trong ngày (Case 16)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(*)
            FROM public.account_transactions
            WHERE business_date = %s AND txn_type = 'REVERSAL';
            """,
            (business_date,),
        )
        reversals_today = int(cur.fetchone()[0])

    if reversals_today == 0 or rng.random() < 0.25:
        # Nếu trong ngày chưa có giao dịch trả nợ nào (ví dụ đầu giờ sáng ngày mới), tạo 1 giao dịch trả nợ trước để đảo
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT at.txn_id
                FROM public.account_transactions at
                WHERE at.business_date = %s
                  AND at.txn_type = 'LOAN_REPAYMENT_DEBIT'
                  AND NOT EXISTS (
                      SELECT 1
                      FROM public.account_transactions rev
                      WHERE rev.reversal_of_txn_id = at.txn_id
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM public.loan_repayments lr
                      WHERE lr.account_txn_id = at.txn_id
                        AND (lr.txn_type IN ('EARLY_SETTLEMENT', 'REVERSAL') OR lr.schedule_id IS NULL)
                  )
                ORDER BY at.txn_id DESC
                LIMIT 5;
                """,
                (business_date,),
            )
            rev_candidates = [int(r[0]) for r in cur.fetchall()]

        if not rev_candidates and reversals_today == 0:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT lc.loan_id, (ls.principal_due + ls.interest_due) AS inst_amt
                    FROM public.loan_contracts lc
                    JOIN public.loan_schedules ls ON ls.loan_id = lc.loan_id
                    WHERE lc.status = 'ACTIVE' AND ls.status = 'UNPAID'
                    ORDER BY lc.loan_id DESC
                    LIMIT 3;
                    """
                )
                seed_rep = cur.fetchone()
            if seed_rep and execute_loan_repayment(
                conn, int(seed_rep[0]), int(seed_rep[1]), business_date, top_up_if_short=True
            ):
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT txn_id
                        FROM public.account_transactions
                        WHERE related_loan_id = %s
                          AND business_date = %s
                          AND txn_type = 'LOAN_REPAYMENT_DEBIT'
                        ORDER BY txn_id DESC
                        LIMIT 1;
                        """,
                        (int(seed_rep[0]), business_date),
                    )
                    row_t = cur.fetchone()
                    if row_t:
                        rev_candidates = [int(row_t[0])]

        if rev_candidates:
            chosen_txn = rng.choice(rev_candidates)
            if execute_repayment_reversal(conn, chosen_txn, business_date):
                stats["reversed"] += 1

    return stats
