"""
Dịch vụ Phân bổ Tiền Trả nợ (Repayment Allocation Waterfall Service)
Theo đúng thứ tự cố định trong rules-credit.txt:
- Ưu tiên kỳ cũ nhất trước (installment_no tăng dần).
- Trong mỗi kỳ, thu theo thứ tự: Phạt (penalty) -> Lãi (interest) -> Gốc (principal).
"""

from dataclasses import dataclass
from typing import List


@dataclass
class ScheduleState:
    schedule_id: int
    installment_no: int
    principal_due: int
    interest_due: int
    penalty_due: int
    principal_paid: int = 0
    interest_paid: int = 0
    penalty_paid: int = 0
    status: str = "UNPAID"

    @property
    def penalty_remaining(self) -> int:
        return max(0, self.penalty_due - self.penalty_paid)

    @property
    def interest_remaining(self) -> int:
        return max(0, self.interest_due - self.interest_paid)

    @property
    def principal_remaining(self) -> int:
        return max(0, self.principal_due - self.principal_paid)

    @property
    def total_remaining(self) -> int:
        return self.penalty_remaining + self.interest_remaining + self.principal_remaining


@dataclass
class InstallmentAllocation:
    schedule_id: int
    installment_no: int
    penalty_amount: int
    interest_amount: int
    principal_amount: int
    new_penalty_paid: int
    new_interest_paid: int
    new_principal_paid: int
    new_status: str

    @property
    def amount(self) -> int:
        return self.penalty_amount + self.interest_amount + self.principal_amount


@dataclass
class AllocationResult:
    allocations: List[InstallmentAllocation]
    total_allocated: int
    total_principal_allocated: int
    unallocated_excess: int


def allocate_repayment(
    payment_amount: int,
    schedules: List[ScheduleState],
) -> AllocationResult:
    """
    Phân bổ số tiền khách trả vào danh sách các kỳ chưa trả hết.
    Trả về chi tiết phân bổ cho từng kỳ và trạng thái mới của kỳ đó.
    """
    if payment_amount <= 0:
        raise ValueError("payment_amount must be > 0")

    ordered = sorted(schedules, key=lambda s: s.installment_no)
    remaining_money = payment_amount
    allocations: List[InstallmentAllocation] = []
    total_allocated = 0
    total_principal = 0

    for sched in ordered:
        if remaining_money <= 0:
            break
        if sched.total_remaining <= 0:
            continue

        # 1. Thu tiền phạt trước
        pen_pay = min(remaining_money, sched.penalty_remaining)
        remaining_money -= pen_pay

        # 2. Thu tiền lãi
        int_pay = min(remaining_money, sched.interest_remaining)
        remaining_money -= int_pay

        # 3. Thu tiền gốc
        prin_pay = min(remaining_money, sched.principal_remaining)
        remaining_money -= prin_pay

        paid_this_inst = pen_pay + int_pay + prin_pay
        if paid_this_inst == 0:
            continue

        new_pen_paid = sched.penalty_paid + pen_pay
        new_int_paid = sched.interest_paid + int_pay
        new_prin_paid = sched.principal_paid + prin_pay

        is_fully_paid = (
            new_pen_paid >= sched.penalty_due
            and new_int_paid >= sched.interest_due
            and new_prin_paid >= sched.principal_due
        )
        new_status = "PAID" if is_fully_paid else "PARTIAL"

        allocations.append(
            InstallmentAllocation(
                schedule_id=sched.schedule_id,
                installment_no=sched.installment_no,
                penalty_amount=pen_pay,
                interest_amount=int_pay,
                principal_amount=prin_pay,
                new_penalty_paid=new_pen_paid,
                new_interest_paid=new_int_paid,
                new_principal_paid=new_prin_paid,
                new_status=new_status,
            )
        )
        total_allocated += paid_this_inst
        total_principal += prin_pay

    return AllocationResult(
        allocations=allocations,
        total_allocated=total_allocated,
        total_principal_allocated=total_principal,
        unallocated_excess=remaining_money,
    )

