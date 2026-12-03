"""
Sinh mã tham chiếu giao dịch (txn_ref_no) có tính xác định (deterministic)
nhằm chống ghi trùng (idempotency) khi retry giao dịch bị lỗi.
"""

from datetime import date


def make_txn_ref(
    prefix: str,
    entity_id: int,
    business_date: date,
    sub_id: int = 0,
    attempt: int = 1,
) -> str:
    """
    Sinh mã giao dịch tối đa 40 ký tự, xác định theo tham số nghiệp vụ.
    Ví dụ:
      - Giải ngân:      DSB-L0000123-20250115-0-1
      - Lương/Nạp CASA: SAL-A0000456-20250105-0-1
      - Trích thu nợ:   REP-L0000123-20250215-1-1
      - Phân bổ kỳ:     RPS-L0000123-20250215-1-1
      - Đảo giao dịch:  REV-T0000999-20250216-0-1
      - Tất toán sớm:   EST-L0000123-20250610-0-1
    """
    ymd = business_date.strftime("%Y%m%d")
    ref = f"{prefix}-{entity_id}-{ymd}-{sub_id}-{attempt}"
    return ref[:40]

