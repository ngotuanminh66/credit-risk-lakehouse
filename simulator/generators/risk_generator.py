"""
Module sinh dữ liệu Rủi ro Tín dụng, Chuyển dịch Hồ sơ Hành vi Markov & Khóa sổ EOD (Risk Generator):
- Chuyển dịch hồ sơ hành vi khách hàng hàng tháng theo chuỗi Markov (sim_internal.customer_behavior & behavior_history)
- Sinh đánh giá tín dụng định kỳ (credit_assessments với trigger = 'PERIODIC_REVIEW')
- Điều phối khóa sổ cuối ngày EOD/COB: tăng DPD, phân loại nhóm nợ 1-5, mở/nâng bậc/đóng collection_cases, kiểm tra 7 bất biến.
"""

import random
from datetime import date
from psycopg2.extras import execute_values
from simulator.core.db import atomic_tx
from simulator.services.approval_service import map_score_to_risk_grade
from simulator.services.eod_service import run_eod_batch


def run_monthly_markov_behavior_transitions(
    conn,
    business_date: date,
    rng: random.Random,
) -> int:
    """
    Thực hiện chuyển dịch chuỗi Markov hàng ngày (trên một tập mẫu khách hàng mỗi ngày,
    và quét rộng hơn vào ngày đầu tháng day == 1):
    - GOOD -> OCCASIONAL_LATE
    - OCCASIONAL_LATE -> GOOD | STRUGGLING
    - STRUGGLING -> OCCASIONAL_LATE (phục hồi) | DEFAULTER (vỡ nợ)
    Ghi nhận lịch sử vào sim_internal.behavior_history (Case 12), giảm thu nhập monthly_income
    khi rơi vào STRUGGLING/DEFAULTER để tự động sinh thêm các ca DTI > 50% (Case 5),
    và sinh PERIODIC_REVIEW trong credit_assessments.
    """
    is_month_start = business_date.day == 1
    sample_limit = 2500 if is_month_start else 250

    with atomic_tx(conn) as cur:
        cur.execute(
            """
            SELECT cb.customer_id, cb.behavior_profile, c.credit_score
            FROM sim_internal.customer_behavior cb
            JOIN public.customers c ON c.customer_id = cb.customer_id
            ORDER BY RANDOM()
            LIMIT %s;
            """,
            (sample_limit,),
        )
        rows = cur.fetchall()

        transitions = []
        periodic_reviews = []

        for cid, profile, score in rows:
            r = rng.random()
            new_profile = profile
            if profile == "GOOD":
                if r < 0.012:
                    new_profile = "OCCASIONAL_LATE"
            elif profile == "OCCASIONAL_LATE":
                if r < 0.045:
                    new_profile = "GOOD"
                elif r < 0.070:
                    new_profile = "STRUGGLING"
            elif profile == "STRUGGLING":
                if r < 0.055:
                    new_profile = "OCCASIONAL_LATE"
                elif r < 0.080:
                    new_profile = "DEFAULTER"

            if new_profile != profile:
                transitions.append((int(cid), profile, new_profile, business_date))
                new_score = max(300, min(850, int(score) + (20 if new_profile == "GOOD" else -25)))
                periodic_reviews.append(
                    (
                        int(cid),
                        None,
                        business_date,
                        new_score,
                        map_score_to_risk_grade(new_score),
                        30.00,
                        100_000_000,
                        "PERIODIC_REVIEW",
                    )
                )

        if transitions:
            for cid, _, new_p, b_date in transitions:
                cur.execute(
                    """
                    UPDATE sim_internal.customer_behavior
                    SET behavior_profile = %s,
                        profile_updated_date = %s,
                        default_after_installment = CASE
                            WHEN %s = 'DEFAULTER' THEN COALESCE(default_after_installment, 2)
                            ELSE default_after_installment
                        END,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE customer_id = %s;
                    """,
                    (new_p, b_date, new_p, cid),
                )
                # Nếu khách hàng rơi vào nhóm STRUGGLING hoặc DEFAULTER, giảm thu nhập monthly_income (-55%)
                # để phản ánh suy giảm thu nhập thực tế (tạo dữ liệu DTI > 50% sau giải ngân & SCD2 cho dbt)
                if new_p in ("STRUGGLING", "DEFAULTER"):
                    cur.execute(
                        """
                        UPDATE public.customer_employment
                        SET monthly_income = GREATEST(5000000, ROUND(monthly_income * 0.45, 0)),
                            updated_at = CURRENT_TIMESTAMP
                        WHERE customer_id = %s AND is_current = TRUE;
                        """,
                        (cid,),
                    )

            execute_values(
                cur,
                """
                INSERT INTO sim_internal.behavior_history (
                    customer_id, old_profile, new_profile, changed_business_date
                ) VALUES %s;
                """,
                transitions,
            )

            execute_values(
                cur,
                """
                INSERT INTO public.credit_assessments (
                    customer_id, evaluated_by_staff_id, business_date,
                    score, internal_risk_grade, dti_ratio,
                    recommended_credit_limit, assessment_trigger
                ) VALUES %s;
                """,
                periodic_reviews,
            )

        return len(transitions)


def run_daily_risk_and_eod(
    conn,
    business_date: date,
    rng: random.Random,
    strict_invariants: bool = True,
) -> date:
    """
    Thực thi chuyển dịch Markov đầu tháng (nếu có) và chạy khóa sổ cuối ngày EOD.
    """
    run_monthly_markov_behavior_transitions(conn, business_date, rng)
    return run_eod_batch(conn, strict_invariants=strict_invariants)

