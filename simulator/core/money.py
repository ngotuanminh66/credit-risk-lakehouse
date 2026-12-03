"""
Hàm làm tròn tiền tệ về đồng nguyên (VND) theo quy tắc ROUND_HALF_UP chuẩn kế toán ngân hàng.
"""

from decimal import Decimal, ROUND_HALF_UP
from typing import Union

Number = Union[int, float, Decimal, str]


def round_vnd(value: Number) -> int:
    """Làm tròn số tiền về đồng nguyên (VND) theo chuẩn ROUND_HALF_UP."""
    d = Decimal(str(value))
    return int(d.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def to_decimal_vnd(value: Number) -> Decimal:
    """Trả về Decimal đã làm tròn đồng nguyên (.00)."""
    d = Decimal(str(value))
    return d.quantize(Decimal("1"), rounding=ROUND_HALF_UP)

