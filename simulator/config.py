"""
Cấu hình trung tâm cho Core Banking OLTP Traffic Simulator.
Đọc biến môi trường hoặc sử dụng giá trị mặc định đã chốt trong Plan v3.
"""

import os
from datetime import date
from pathlib import Path
from pydantic import BaseModel, Field


def _load_dotenv_file() -> None:
    """Tự động nạp biến môi trường từ file .env ở thư mục gốc của dự án (nếu có)."""
    env_path = Path(__file__).resolve().parent.parent / ".env"
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip("'").strip('"')
        # Chỉ gán nếu biến môi trường chưa được truyền trực tiếp từ shell
        if key and key not in os.environ:
            os.environ[key] = val


_load_dotenv_file()


class ApprovalThresholds(BaseModel):
    max_allowed_debt_group: int = 2
    min_score_unsecured: int = 620
    min_score_secured: int = 550
    max_dti_ratio: float = 50.0  # %


class BehaviorWeights(BaseModel):
    good: float = 0.70
    occasional_late: float = 0.20
    struggling: float = 0.08
    defaulter: float = 0.02


class SimulatorConfig(BaseModel):
    # 1. Database Connection
    db_host: str = Field(default_factory=lambda: os.getenv("DB_HOST", "localhost"))
    db_port: int = Field(default_factory=lambda: int(os.getenv("DB_PORT", "5432")))
    db_name: str = Field(default_factory=lambda: os.getenv("DB_NAME", "core_banking"))
    db_user: str = Field(default_factory=lambda: os.getenv("DB_USER", "bank_admin"))
    db_password: str = Field(default_factory=lambda: os.getenv("DB_PASSWORD", "bank_password"))

    # 2. Time & Rate Control (Nén thời gian 60x: 1 phút thực = 1 giờ mô phỏng -> 24 phút thực = 1 ngày nghiệp vụ)
    time_compression: float = Field(default_factory=lambda: float(os.getenv("TIME_COMPRESSION", "60.0")))
    target_mb_per_business_day: float = Field(
        default_factory=lambda: float(os.getenv("TARGET_MB_PER_BUSINESS_DAY", "10.0"))
    )
    max_total_db_gb: float = Field(default_factory=lambda: float(os.getenv("MAX_TOTAL_DB_GB", "5.0")))

    # 3. Backfill & Scale Settings
    seed: int = Field(default_factory=lambda: int(os.getenv("SIM_SEED", "2026")))
    backfill_start_date: date = date(2025, 1, 1)
    backfill_months: int = Field(default_factory=lambda: int(os.getenv("BACKFILL_MONTHS", "12")))
    initial_customers: int = Field(default_factory=lambda: int(os.getenv("INITIAL_CUSTOMERS", "5000")))
    daily_new_customers: int = Field(default_factory=lambda: int(os.getenv("DAILY_NEW_CUSTOMERS", "320")))
    daily_loan_applications: int = Field(default_factory=lambda: int(os.getenv("DAILY_LOAN_APPLICATIONS", "380")))

    # 4. Business Rules & Risk Parameters
    approval: ApprovalThresholds = Field(default_factory=ApprovalThresholds)
    behavior_weights: BehaviorWeights = Field(default_factory=BehaviorWeights)
    reversal_probability: float = 0.004  # ~0.4% giao dịch trả nợ bị đảo
    early_settlement_daily_prob: float = 0.0005  # Xác suất hợp đồng active tất toán sớm mỗi ngày
    strict_invariants: bool = True

    @property
    def sim_day_real_seconds(self) -> float:
        """Số giây thực tế cho 1 ngày nghiệp vụ (24 giờ * 3600 / time_compression)."""
        return (24.0 * 3600.0) / self.time_compression


settings = SimulatorConfig()

