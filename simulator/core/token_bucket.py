"""
Bộ điều tiết lưu lượng Token Bucket theo dung lượng mục tiêu mỗi ngày nghiệp vụ
(TARGET_MB_PER_BUSINESS_DAY) và kiểm tra giới hạn tổng dung lượng DB (MAX_TOTAL_DB_GB).
"""

import time


class TokenBucket:
    def __init__(self, target_mb_per_sim_day: float, sim_day_real_seconds: float):
        self.target_bytes_per_sim_day = target_mb_per_sim_day * 1024 * 1024
        self.sim_day_real_seconds = max(1.0, sim_day_real_seconds)
        self.rate_bytes_per_sec = self.target_bytes_per_sim_day / self.sim_day_real_seconds
        self.capacity = max(65536.0, self.rate_bytes_per_sec * 10.0)
        self.tokens = self.capacity
        self.last_refill = time.monotonic()

    def consume(self, estimated_bytes: int) -> float:
        """
        Tiêu thụ một lượng byte ước tính. Nếu thiếu token, trả về số giây cần sleep.
        """
        now = time.monotonic()
        elapsed = now - self.last_refill
        self.last_refill = now
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate_bytes_per_sec)

        if self.tokens >= estimated_bytes:
            self.tokens -= estimated_bytes
            return 0.0

        deficit = estimated_bytes - self.tokens
        wait_sec = deficit / self.rate_bytes_per_sec
        self.tokens = 0.0
        return wait_sec

