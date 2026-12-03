"""
Dịch vụ Thẩm định & Phê duyệt Hồ sơ Vay (Loan Approval Service)
Kiểm tra theo đúng thứ tự 4 quy tắc trong rules-credit.txt:
1. Không có nợ xấu: worst_debt_group <= 2.
2. Điểm tín dụng đủ ngưỡng theo loại sản phẩm (tín chấp cao hơn thế chấp).
3. DTI (Debt-to-Income) không vượt ngưỡng (mặc định 50%).
4. Sản phẩm yêu cầu tài sản thế chấp thì phải có TSĐB với giá trị định giá * max_ltv_ratio >= số tiền vay.
"""

from dataclasses import dataclass
from typing import Optional
from simulator.config import ApprovalThresholds, settings
from simulator.services.schedule_service import generate_repayment_schedule


@dataclass
class ApprovalDecision:
    approved: bool
    reason: str
    dti_ratio: float
    internal_risk_grade: str
    approved_amount: int
    recommended_limit: int


def map_score_to_risk_grade(score: int) -> str:
    """Quy đổi điểm tín dụng (300 - 850) sang xếp hạng rủi ro nội bộ."""
    if score >= 780:
        return "AAA"
    if score >= 730:
        return "AA"
    if score >= 680:
        return "A"
    if score >= 630:
        return "BBB"
    if score >= 580:
        return "BB"
    if score >= 530:
        return "B"
    if score >= 480:
        return "CCC"
    return "D"


def evaluate_loan_application(
    *,
    worst_debt_group: int,
    credit_score: int,
    monthly_income: int,
    existing_monthly_debt_service: int,
    requested_amount: int,
    requested_tenure_months: int,
    annual_interest_rate: float,
    loan_category: str,
    repayment_method: str,
    requires_collateral: bool,
    collateral_appraised_value: Optional[int] = None,
    collateral_max_ltv_pct: float = 70.0,
    thresholds: Optional[ApprovalThresholds] = None,
) -> ApprovalDecision:
    """Đánh giá hồ sơ vay theo 4 quy tắc tuần tự."""
    cfg = thresholds or settings.approval
    risk_grade = map_score_to_risk_grade(credit_score)

    # Tính nghĩa vụ trả nợ kỳ đầu của khoản vay mới
    first_inst = generate_repayment_schedule(
        principal=requested_amount,
        annual_rate_pct=annual_interest_rate,
        tenure_months=requested_tenure_months,
        disbursement_date=__import__("datetime").date(2025, 1, 1),
        repayment_method=repayment_method,
    )[0]
    new_monthly_payment = first_inst.total_due

    if monthly_income <= 0:
        dti_ratio = 999.99
    else:
        dti_ratio = round(
            ((existing_monthly_debt_service + new_monthly_payment) / float(monthly_income)) * 100.0,
            2,
        )

    recommended_limit = max(0, int(monthly_income * 12))

    # Quy tắc 1: Nhóm nợ xấu nhất không vượt nhóm 2
    if worst_debt_group > cfg.max_allowed_debt_group:
        return ApprovalDecision(
            approved=False,
            reason="REJECTED_BAD_DEBT_GROUP",
            dti_ratio=min(dti_ratio, 999.99),
            internal_risk_grade=risk_grade,
            approved_amount=0,
            recommended_limit=recommended_limit,
        )

    # Quy tắc 2: Điểm tín dụng đủ ngưỡng theo loại sản phẩm
    min_score = (
        cfg.min_score_unsecured
        if loan_category == "UNSECURED_CONSUMER"
        else cfg.min_score_secured
    )
    if credit_score < min_score:
        return ApprovalDecision(
            approved=False,
            reason="REJECTED_LOW_CREDIT_SCORE",
            dti_ratio=min(dti_ratio, 999.99),
            internal_risk_grade=risk_grade,
            approved_amount=0,
            recommended_limit=recommended_limit,
        )

    # Quy tắc 3: DTI không vượt ngưỡng
    if dti_ratio > cfg.max_dti_ratio:
        return ApprovalDecision(
            approved=False,
            reason="REJECTED_HIGH_DTI",
            dti_ratio=min(dti_ratio, 999.99),
            internal_risk_grade=risk_grade,
            approved_amount=0,
            recommended_limit=recommended_limit,
        )

    # Quy tắc 4: Tài sản đảm bảo đủ LTV nếu sản phẩm yêu cầu
    if requires_collateral:
        if not collateral_appraised_value or collateral_appraised_value <= 0:
            return ApprovalDecision(
                approved=False,
                reason="REJECTED_MISSING_COLLATERAL",
                dti_ratio=min(dti_ratio, 999.99),
                internal_risk_grade=risk_grade,
                approved_amount=0,
                recommended_limit=recommended_limit,
            )
        max_loan_by_ltv = int(collateral_appraised_value * (collateral_max_ltv_pct / 100.0))
        if requested_amount > max_loan_by_ltv:
            return ApprovalDecision(
                approved=False,
                reason="REJECTED_INSUFFICIENT_COLLATERAL_LTV",
                dti_ratio=min(dti_ratio, 999.99),
                internal_risk_grade=risk_grade,
                approved_amount=0,
                recommended_limit=max_loan_by_ltv,
            )

    return ApprovalDecision(
        approved=True,
        reason="APPROVED",
        dti_ratio=dti_ratio,
        internal_risk_grade=risk_grade,
        approved_amount=requested_amount,
        recommended_limit=max(recommended_limit, requested_amount),
    )

