"""
Dịch vụ tính toán Lịch trả nợ (Loan Schedule Service) theo 2 phương thức:
1. ANNUITY (Trả góp đều hàng tháng: PMT cố định, gốc tăng dần, lãi giảm dần, kỳ cuối bù làm tròn).
2. EQUAL_PRINCIPAL (Trả gốc đều hàng tháng, lãi tính trên dư nợ thực tế giảm dần).
"""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import List
from simulator.core.clock import add_months
from simulator.core.money import round_vnd


@dataclass
class ScheduleInstallment:
    installment_no: int
    due_date: date
    principal_due: int
    interest_due: int

    @property
    def total_due(self) -> int:
        return self.principal_due + self.interest_due


def calculate_annuity_pmt(principal: int, annual_rate_pct: float, tenure_months: int) -> int:
    """
    Tính số tiền trả đều mỗi kỳ (PMT):
    PMT = P * r / (1 - (1 + r)^(-n)) với r = lãi năm / 12.
    """
    if tenure_months <= 0:
        raise ValueError("tenure_months must be > 0")
    r = Decimal(str(annual_rate_pct)) / Decimal("1200")
    if r == 0:
        return round_vnd(Decimal(principal) / Decimal(tenure_months))
    factor = (Decimal("1") + r) ** (-tenure_months)
    pmt = Decimal(principal) * r / (Decimal("1") - factor)
    return round_vnd(pmt)


def generate_repayment_schedule(
    principal: int,
    annual_rate_pct: float,
    tenure_months: int,
    disbursement_date: date,
    repayment_method: str = "ANNUITY",
) -> List[ScheduleInstallment]:
    """
    Sinh toàn bộ bảng kế hoạch trả nợ theo kỳ hạn.
    Đảm bảo bất biến: Tổng principal_due của mọi kỳ == principal (disbursed_amount).
    """
    if principal <= 0 or tenure_months <= 0:
        raise ValueError("principal and tenure_months must be positive")

    method = repayment_method.upper()
    r = Decimal(str(annual_rate_pct)) / Decimal("1200")
    remaining_principal = principal
    schedule: List[ScheduleInstallment] = []

    if method == "ANNUITY":
        pmt = calculate_annuity_pmt(principal, annual_rate_pct, tenure_months)
        for k in range(1, tenure_months + 1):
            due_dt = add_months(disbursement_date, k)
            interest_k = round_vnd(Decimal(remaining_principal) * r)
            if k < tenure_months:
                principal_k = pmt - interest_k
                if principal_k > remaining_principal:
                    principal_k = remaining_principal
            else:
                # Kỳ cuối trả hết gốc còn lại để tổng gốc khớp tuyệt đối với số tiền giải ngân
                principal_k = remaining_principal

            remaining_principal -= principal_k
            schedule.append(
                ScheduleInstallment(
                    installment_no=k,
                    due_date=due_dt,
                    principal_due=principal_k,
                    interest_due=interest_k,
                )
            )

    elif method == "EQUAL_PRINCIPAL":
        fixed_principal = round_vnd(Decimal(principal) / Decimal(tenure_months))
        for k in range(1, tenure_months + 1):
            due_dt = add_months(disbursement_date, k)
            interest_k = round_vnd(Decimal(remaining_principal) * r)
            if k < tenure_months:
                principal_k = min(fixed_principal, remaining_principal)
            else:
                principal_k = remaining_principal

            remaining_principal -= principal_k
            schedule.append(
                ScheduleInstallment(
                    installment_no=k,
                    due_date=due_dt,
                    principal_due=principal_k,
                    interest_due=interest_k,
                )
            )
    else:
        raise ValueError(f"Unsupported repayment_method: {repayment_method}")

    return schedule


def calculate_daily_penalty_increment(
    overdue_principal: int,
    base_interest_rate_pct: float,
    overdue_penalty_rate_pct: float = 150.0,
) -> int:
    """
    Tính tiền phạt quá hạn cho 1 ngày:
    Lãi phạt năm = base_interest_rate * (overdue_penalty_rate / 100).
    Ví dụ: lãi trong hạn 24%/năm, phạt 150% -> lãi phạt năm = 36%/năm.
    """
    if overdue_principal <= 0:
        return 0
    annual_penalty_rate = (
        Decimal(str(base_interest_rate_pct))
        * Decimal(str(overdue_penalty_rate_pct))
        / Decimal("10000")
    )
    daily_penalty = Decimal(overdue_principal) * annual_penalty_rate / Decimal("365")
    return round_vnd(daily_penalty)


def calculate_accrued_penalty_for_days(
    overdue_principal: int,
    annual_penalty_rate_pct: float,
    overdue_days: int,
) -> int:
    """
    Tính tổng tiền phạt quá hạn sau overdue_days ngày:
    round_vnd(overdue_principal * (annual_penalty_rate_pct / 100) * overdue_days / 365).
    Khớp ví dụ rules-credit.txt: 7.455.960 * 36% * 15 / 365 = 110.307.
    """
    if overdue_principal <= 0 or overdue_days <= 0:
        return 0
    rate = Decimal(str(annual_penalty_rate_pct)) / Decimal("100")
    total = Decimal(overdue_principal) * rate * Decimal(overdue_days) / Decimal("365")
    return round_vnd(total)

