"""
Dịch vụ Kiểm tra 7 Bất biến Sổ cái & Rủi ro Tín dụng (Invariant Verification Service)
Chạy sau mỗi kỳ EOD (và hỗ trợ CLI `python main.py check`) theo đúng rules-credit.txt:
1. accounts.balance == balance_after của giao dịch mới nhất của tài khoản.
2. Tổng principal_amount trong loan_repayments theo hợp đồng (cộng cả REVERSAL & EARLY_SETTLEMENT)
   == disbursed_amount - outstanding_principal.
3. Tổng principal_due của mọi kỳ theo hợp đồng == disbursed_amount.
4. Tổng các cột *_paid của từng kỳ == tổng các dòng loan_repayments gắn với kỳ đó (schedule_id).
5. amount == principal_amount + interest_amount + penalty_amount ở mọi dòng loan_repayments.
6. Mỗi hợp đồng đang hoạt động có đúng một nhóm nợ khớp với DPD theo bảng debt_group_rules.
7. customers.worst_debt_group == nhóm nợ cao nhất trong các hợp đồng đang hoạt động của khách (về 1 nếu không có).
"""

from dataclasses import dataclass
from typing import List


@dataclass
class InvariantViolation:
    code: str
    description: str
    violation_count: int


INVARIANT_QUERIES = [
    (
        "INV_01_ACCOUNT_BALANCE_MATCH_LATEST_TXN",
        "accounts.balance bằng balance_after của giao dịch mới nhất của tài khoản",
        """
        WITH latest_txn AS (
            SELECT DISTINCT ON (account_id)
                account_id,
                balance_after
            FROM public.account_transactions
            ORDER BY account_id, txn_id DESC
        )
        SELECT COUNT(*)
        FROM public.accounts a
        LEFT JOIN latest_txn lt ON lt.account_id = a.account_id
        WHERE a.balance <> COALESCE(lt.balance_after, 0.00);
        """,
    ),
    (
        "INV_02_REPAYMENT_PRINCIPAL_MATCH_CONTRACT",
        "Tổng principal_amount trong loan_repayments theo hợp đồng bằng disbursed_amount trừ outstanding_principal",
        """
        WITH rep_sum AS (
            SELECT loan_id, COALESCE(SUM(principal_amount), 0.00) AS total_prin_paid
            FROM public.loan_repayments
            GROUP BY loan_id
        )
        SELECT COUNT(*)
        FROM public.loan_contracts lc
        LEFT JOIN rep_sum rs ON rs.loan_id = lc.loan_id
        WHERE (lc.disbursed_amount - lc.outstanding_principal) <> COALESCE(rs.total_prin_paid, 0.00);
        """,
    ),
    (
        "INV_03_SCHEDULE_PRINCIPAL_SUM_MATCH_DISBURSED",
        "Tổng gốc phải trả (principal_due) của mọi kỳ bằng disbursed_amount",
        """
        WITH sched_sum AS (
            SELECT loan_id, COALESCE(SUM(principal_due), 0.00) AS total_prin_due
            FROM public.loan_schedules
            GROUP BY loan_id
        )
        SELECT COUNT(*)
        FROM public.loan_contracts lc
        LEFT JOIN sched_sum ss ON ss.loan_id = lc.loan_id
        WHERE lc.disbursed_amount <> COALESCE(ss.total_prin_due, 0.00);
        """,
    ),
    (
        "INV_04_SCHEDULE_PAID_MATCH_REPAYMENTS",
        "Tổng các cột đã trả của từng kỳ bằng tổng các dòng loan_repayments gắn với kỳ đó",
        """
        WITH sched_rep AS (
            SELECT
                schedule_id,
                COALESCE(SUM(principal_amount), 0.00) AS sum_prin,
                COALESCE(SUM(interest_amount), 0.00) AS sum_int,
                COALESCE(SUM(penalty_amount), 0.00) AS sum_pen
            FROM public.loan_repayments
            WHERE schedule_id IS NOT NULL
            GROUP BY schedule_id
        )
        SELECT COUNT(*)
        FROM public.loan_schedules ls
        LEFT JOIN sched_rep sr ON sr.schedule_id = ls.schedule_id
        WHERE ls.principal_paid <> COALESCE(sr.sum_prin, 0.00)
           OR ls.interest_paid <> COALESCE(sr.sum_int, 0.00)
           OR ls.penalty_paid <> COALESCE(sr.sum_pen, 0.00);
        """,
    ),
    (
        "INV_05_REPAYMENT_AMOUNT_COMPONENTS_SUM",
        "amount bằng tổng ba thành phần (principal + interest + penalty) ở mọi dòng trả nợ",
        """
        SELECT COUNT(*)
        FROM public.loan_repayments
        WHERE amount <> (principal_amount + interest_amount + penalty_amount);
        """,
    ),
    (
        "INV_06_CONTRACT_DEBT_GROUP_MATCH_DPD",
        "Mỗi hợp đồng đang hoạt động có đúng một nhóm nợ khớp với DPD của nó theo bảng quy tắc",
        """
        SELECT COUNT(*)
        FROM public.loan_contracts lc
        LEFT JOIN public.debt_group_rules dgr
            ON lc.days_past_due BETWEEN dgr.min_dpd AND dgr.max_dpd
        WHERE lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
          AND (dgr.group_code IS NULL OR lc.debt_group <> dgr.group_code);
        """,
    ),
    (
        "INV_07_CUSTOMER_WORST_DEBT_GROUP_MATCH_CONTRACTS",
        "customers.worst_debt_group bằng nhóm cao nhất trong các hợp đồng đang hoạt động của khách",
        """
        WITH active_max AS (
            SELECT
                customer_id,
                MAX(debt_group) AS max_group
            FROM public.loan_contracts
            WHERE status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
            GROUP BY customer_id
        )
        SELECT COUNT(*)
        FROM public.customers c
        LEFT JOIN active_max am ON am.customer_id = c.customer_id
        WHERE c.worst_debt_group <> COALESCE(am.max_group, 1);
        """,
    ),
]


def check_all_invariants(conn, strict: bool = True) -> List[InvariantViolation]:
    """
    Thực thi toàn bộ 7 truy vấn bất biến.
    Nếu strict=True và có bất kỳ vi phạm nào, ném AssertionError ngay lập tức.
    """
    results: List[InvariantViolation] = []
    with conn.cursor() as cur:
        for code, desc, sql in INVARIANT_QUERIES:
            cur.execute(sql)
            count = int(cur.fetchone()[0])
            results.append(
                InvariantViolation(
                    code=code,
                    description=desc,
                    violation_count=count,
                )
            )

    failed = [r for r in results if r.violation_count > 0]
    if strict and failed:
        msg_lines = ["Phát hiện vi phạm bất biến (Invariants Failed):"]
        for f in failed:
            msg_lines.append(f"  - [{f.code}] ({f.violation_count} lỗi): {f.description}")
        raise AssertionError("\n".join(msg_lines))

    return results

