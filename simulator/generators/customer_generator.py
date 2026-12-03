"""
Module sinh dữ liệu Khách hàng (Customer Generator):
Sinh dữ liệu đồng bộ cho các bảng:
- public.customers
- public.customer_addresses
- public.customer_employment
- public.credit_assessments (trigger = 'ONBOARDING')
- public.accounts (Tài khoản CASA / Lương)
- public.account_transactions (Số dư ban đầu nếu có)
- sim_internal.customer_behavior (Hồ sơ hành vi ẩn: GOOD, OCCASIONAL_LATE, STRUGGLING, DEFAULTER)
"""

import random
from datetime import date, timedelta
from typing import List, Tuple
from psycopg2.extras import execute_values
from simulator.config import settings
from simulator.core.db import atomic_tx
from simulator.core.money import round_vnd
from simulator.core.refno import make_txn_ref
from simulator.services.approval_service import map_score_to_risk_grade
# --- HỌ VÀ TÊN ---

HO_VN = [
    # Top họ phổ biến nhất
    "Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Huỳnh", "Phan", "Vũ", "Võ", "Đặng",
    "Bùi", "Đỗ", "Hồ", "Ngô", "Dương", "Lý", "Đinh", "Đoàn", "Trương", "Mai",
    # Mở rộng thêm các họ phổ biến khác
    "Lâm", "Hà", "Trịnh", "Lương", "Phùng", "Cao", "Tạ", "Châu", "Vương", "Tô",
    "Lưu", "Chu", "Diệp", "Doãn", "Văn", "La", "Nghiêm", "Tống", "Quách", "Đào",
]

DEM_NAM = [
    "Văn", "Hữu", "Đức", "Minh", "Quốc", "Thành", "Gia", "Tuấn", "Anh", "Hoàng",
    "Hải", "Quang", "Đình", "Trọng", "Bảo", "Công", "Đăng", "Khánh", "Ngọc", "Duy",
    "Thế", "Tiến", "Trung", "Nhật", "Hồng", "Phú", "Thái", "Xuân", "Việt", "Thiên",
]

DEM_NU = [
    "Thị", "Ngọc", "Thu", "Phương", "Thanh", "Ánh", "Mai", "Bích", "Khánh", "Lan",
    "Hồng", "Mỹ", "Kim", "Như", "Cẩm", "Bảo", "Thảo", "Diệu", "Hoài", "Minh",
    "Tuyết", "Trúc", "Yến", "Tường", "Hà", "Thục", "Kiều", "Gia", "Tú", "Thùy",
]

TEN_NAM = [
    "Hùng", "Dũng", "Tuấn", "Nam", "Hải", "Long", "Phong", "Quân", "Kiên", "Đạt",
    "Bình", "Cường", "Thắng", "Hiếu", "Phúc", "Khang", "Bảo", "Sơn", "Tùng", "Việt",
    "Khoa", "Nguyên", "Huy", "Triết", "Lâm", "Trí", "Nghĩa", "Tài", "Vinh", "Khôi",
    "An", "Tâm", "Thịnh", "Toàn", "Quang", "Tú", "Hưng", "Duy", "Nhật", "Phát",
]

TEN_NU = [
    "Linh", "Hương", "Trang", "Huyền", "Thảo", "Hà", "Mai", "Lan", "Phương", "Vy",
    "Anh", "Nhi", "Ngọc", "Yến", "Tâm", "Trinh", "Chi", "Dung", "Quỳnh", "Châu",
    "My", "Hân", "Thư", "Trâm", "Ngân", "Tiên", "Vân", "Quyên", "Giang", "Cúc",
    "Diệp", "Thy", "Uyên", "Ly", "Xuân", "Đan", "Nhã", "Thơ", "Băng", "Bình",
]

# --- ĐỊA CHỈ ---

STREETS = [
    # Tuyến đường phổ biến toàn quốc (Hà Nội, TP.HCM, Đà Nẵng, Cần Thơ...)
    "Nguyễn Trãi", "Lê Lợi", "Trần Hưng Đạo", "Hai Bà Trưng", "Lý Thường Kiệt",
    "Nguyễn Văn Cừ", "Điện Biên Phủ", "Quang Trung", "Cách Mạng Tháng 8", "Võ Văn Kiệt",
    "Phạm Văn Đồng", "Nguyễn Thị Minh Khai", "Hoàng Hoa Thám", "Phan Đình Phùng",
    "Nguyễn Huệ", "Lê Duẩn", "Bà Triệu", "Phố Huế", "Kim Mã", "Cầu Giấy",
    "Hoàng Diệu", "Xã Đàn", "Trường Chinh", "Khuất Duy Tiến", "Võ Thị Sáu",
    "Nam Kỳ Khởi Nghĩa", "Pasteur", "Cộng Hòa", "Phan Đăng Lưu", "Lê Văn Sỹ",
    "Nguyễn Văn Linh", "Hùng Vương", "Bạch Đằng", "Nguyễn Thái Học", "Trần Phú",
]

WARDS = [
    # Phường đánh số
    "Phường 1", "Phường 2", "Phường 3", "Phường 5", "Phường 7", "Phường 10", "Phường 12", "Phường 15",
    # Hà Nội
    "Phường Dịch Vọng", "Phường Trung Hòa", "Phường Mỹ Đình 1", "Phường Mỹ Đình 2",
    "Phường Cống Vị", "Phường Kim Mã", "Phường Hàng Bạc", "Phường Tràng Tiền",
    "Phường Khương Trung", "Phường Ô Chợ Dừa", "Phường Bách Khoa", "Phường Yên Hòa",
    # TP. Hồ Chí Minh
    "Phường Bến Nghé", "Phường Bến Thành", "Phường Tân Phong", "Phường Thảo Điền",
    "Phường An Phú", "Phường Hiệp Bình Chánh", "Phường Đa Kao", "Phường Võ Thị Sáu",
    # Đà Nẵng, Hải Phòng, Cần Thơ
    "Phường Hải Châu 1", "Phường Thạch Thang", "Phường Hoàng Văn Thụ", "Phường An Khánh",
]

DISTRICTS = [
    # Hà Nội
    "Quận Cầu Giấy", "Quận Đống Đa", "Quận Thanh Xuân", "Quận Ba Đình",
    "Quận Hoàn Kiếm", "Quận Hai Bà Trưng", "Quận Nam Từ Liêm", "Quận Bắc Từ Liêm",
    "Quận Hà Đông", "Quận Long Biên", "Huyện Gia Lâm", "Huyện Đông Anh",
    # TP. Hồ Chí Minh
    "Quận 1", "Quận 3", "Quận 5", "Quận 7", "Quận 10", "Quận Tân Bình",
    "Quận Bình Thạnh", "Quận Phú Nhuận", "Quận Gò Vấp", "TP. Thủ Đức",
    # Các tỉnh/thành phố trực thuộc khác
    "Quận Hải Châu", "Quận Sơn Trà", "Quận Thanh Khê",   # Đà Nẵng
    "Quận Ngô Quyền", "Quận Hồng Bàng", "Quận Lê Chân",   # Hải Phòng
    "Quận Ninh Kiều", "Quận Bình Thủy", "Quận Cái Răng",  # Cần Thơ
]

# --- CÔNG TY, NGÀNH NGHỀ & VỊ TRÍ ---

COMPANIES = [
    # Công nghệ / Phần mềm
    ("Công ty Cổ phần FPT", "IT_SOFTWARE", "Kỹ sư Phần mềm"),
    ("Công ty TNHH Phần mềm VNG", "IT_SOFTWARE", "Kỹ sư Backend"),
    ("Tập đoàn Công nghệ CMC", "IT_SOFTWARE", "Chuyên viên Phân tích Dữ liệu"),
    ("Công ty CP Giải pháp Phần mềm Bravo", "IT_SOFTWARE", "Kỹ sư Cầu nối (BrSE)"),

    # Viễn thông
    ("Tập đoàn Viettel", "TELECOM", "Chuyên viên Hệ thống"),
    ("Tập đoàn Bưu chính Viễn thông Việt Nam (VNPT)", "TELECOM", "Kỹ sư Mạng & Hạ tầng"),
    ("Tổng Công ty Viễn thông MobiFone", "TELECOM", "Chuyên viên Tối ưu Mạng"),

    # Sản xuất & Chế tạo
    ("Công ty TNHH Samsung Electronics VN", "MANUFACTURING", "Kỹ sư Dây chuyền"),
    ("Tổ hợp Cơ khí VinFast", "MANUFACTURING", "Kỹ sư Quản lý Chất lượng (QA/QC)"),
    ("Công ty TNHH Canon Việt Nam", "MANUFACTURING", "Kỹ thuật viên Tự động hóa"),
    ("Công ty Cổ phần Tập đoàn Hòa Phát", "MANUFACTURING", "Kỹ sư Luyện kim"),

    # Ngân hàng & Tài chính
    ("Ngân hàng TMCP Ngoại thương (Vietcombank)", "BANKING_FINANCE", "Chuyên viên Tín dụng"),
    ("Ngân hàng TMCP Kỹ Thương Việt Nam (Techcombank)", "BANKING_FINANCE", "Chuyên viên Quản trị Rủi ro"),
    ("Ngân hàng TMCP Quân đội (MBBank)", "BANKING_FINANCE", "Chuyên viên Kế toán"),
    ("Công ty Cổ phần Chứng khoán SSI", "BANKING_FINANCE", "Chuyên viên Phân tích Đầu tư"),

    # Bán lẻ & F&B
    ("Công ty CP Thế Giới Di Động", "RETAIL", "Quản lý Cửa hàng"),
    ("Công ty Cổ phần Bán lẻ Kỹ thuật số FPT (FPT Shop)", "RETAIL", "Nhân viên Bán hàng"),
    ("Tập đoàn Masan", "CONSUMER_GOODS", "Giám sát Mại vụ (Sales Supervisor)"),
    ("Công ty CP Golden Gate", "HOSPITALITY_FB", "Quản lý Nhà hàng"),

    # Logistics & Vận tải
    ("Tổng Công ty Hàng Hải Việt Nam (VIMC)", "LOGISTICS", "Chuyên viên Điều vận"),
    ("Công ty CP Giao Hàng Tiết Kiệm", "LOGISTICS", "Điều phối viên Giao nhận"),
    ("Tổng Công ty Bưu điện Việt Nam (VNPost)", "LOGISTICS", "Chuyên viên Khai thác Bưu chính"),

    # Y tế & Dược phẩm
    ("Bệnh viện Đa khoa Quốc tế Vinmec", "HEALTHCARE", "Bác sĩ Chuyên khoa"),
    ("Bệnh viện Đa khoa Trung ương", "HEALTHCARE", "Điều dưỡng viên"),
    ("Công ty Cổ phần Dược Hậu Giang", "PHARMACEUTICAL", "Dược sĩ Nghiên cứu (R&D)"),

    # Giáo dục & Đào tạo
    ("Trường Đại học Kinh tế Quốc dân", "EDUCATION", "Giảng viên"),
    ("Trường Đại học Bách khoa Hà Nội", "EDUCATION", "Nghiên cứu viên"),
    ("Công ty CP Đầu tư Apax Holdings", "EDUCATION", "Tư vấn Giáo dục"),

    # Xây dựng & Bất động sản
    ("Công ty CP Xây dựng Coteccons", "CONSTRUCTION", "Kỹ sư Xây dựng"),
    ("Tập đoàn Xây dựng Hòa Bình", "CONSTRUCTION", "Giám sát Công trình"),
    ("Công ty Cổ phần Vinhomes", "REAL_ESTATE", "Chuyên viên Phát triển Dự án"),

    # Thương mại & Tự do
    ("Hộ Kinh doanh Thương mại Tự do", "COMMERCE", "Chủ hộ Kinh doanh"),
    ("Công ty TNHH Tư vấn & Dịch vụ Tổng hợp", "SERVICES", "Chuyên viên Tư vấn Khách hàng"),
]

def choose_behavior_profile(rng: random.Random) -> Tuple[str, int]:
    """
    Chọn hồ sơ hành vi ẩn theo tỷ trọng:
    - GOOD: ~70%
    - OCCASIONAL_LATE: ~20%
    - STRUGGLING: ~8%
    - DEFAULTER: ~2% (trả 1-3 kỳ rồi ngừng hẳn)
    """
    w = settings.behavior_weights
    r = rng.random()
    if r < w.good:
        return "GOOD", 0
    if r < w.good + w.occasional_late:
        return "OCCASIONAL_LATE", 0
    if r < w.good + w.occasional_late + w.struggling:
        return "STRUGGLING", 0
    return "DEFAULTER", rng.choice([0, 1, 2])


def generate_vietnamese_person(rng: random.Random) -> Tuple[str, str]:
    r = rng.random()
    if r < 0.49:
        gender = "MALE"
    elif r < 0.98:
        gender = "FEMALE"
    else:
        gender = "OTHER"

    ho = rng.choice(HO_VN)
    if gender == "MALE":
        dem = rng.choice(DEM_NAM)
        ten = rng.choice(TEN_NAM)
    elif gender == "FEMALE":
        dem = rng.choice(DEM_NU).capitalize()
        ten = rng.choice(TEN_NU)
    else:
        dem = rng.choice(DEM_NAM + DEM_NU).capitalize()
        ten = rng.choice(TEN_NAM + TEN_NU)
    return f"{ho} {dem} {ten}", gender


def fetch_branch_and_staff_map(cur) -> Tuple[List[Tuple[int, str]], dict]:
    """Lấy danh sách (branch_id, province_code) và map branch_id -> credit_officer_id."""
    cur.execute("SELECT branch_id, province_code FROM public.branches WHERE is_active = TRUE ORDER BY branch_id;")
    branches = cur.fetchall()
    cur.execute(
        "SELECT branch_id, staff_id FROM public.staff WHERE role_code = 'CREDIT_OFFICER' AND status = 'ACTIVE';"
    )
    officer_map = {}
    for b_id, s_id in cur.fetchall():
        officer_map.setdefault(b_id, []).append(s_id)
    return branches, officer_map


def create_customers_batch(
    conn,
    count: int,
    business_date: date,
    rng: random.Random,
) -> List[int]:
    """
    Sinh hàng loạt `count` khách hàng mới trong 1 giao dịch nguyên tử.
    Khởi tạo đầy đủ: customers, customer_addresses, customer_employment,
    credit_assessments (ONBOARDING), accounts, account_transactions (nạp tiền ban đầu)
    và sim_internal.customer_behavior.
    """
    if count <= 0:
        return []

    with atomic_tx(conn) as cur:
        branches, officer_map = fetch_branch_and_staff_map(cur)
        cur.execute("SELECT COALESCE(MAX(customer_id), 0) FROM public.customers;")
        start_seq = int(cur.fetchone()[0]) + 1

        cust_rows = []
        meta_list = []

        for i in range(count):
            seq = start_seq + i
            branch_id, province_code = rng.choice(branches)
            full_name, gender = generate_vietnamese_person(rng)
            age_days = rng.randint(23 * 365, 58 * 365)
            dob = business_date - timedelta(days=age_days)
            cif_number = f"CIF{seq:08d}"
            national_id = f"0{rng.randint(10, 96):02d}{seq:09d}"
            phone_number = f"09{rng.randint(10, 99):02d}{seq % 1000000:06d}"
            email = f"khachhang.{seq}@mail.vn"

            profile, default_after = choose_behavior_profile(rng)
            if profile == "GOOD":
                credit_score = rng.randint(650, 820)
                monthly_income = round_vnd(rng.randint(18, 65) * 1_000_000)
            elif profile == "OCCASIONAL_LATE":
                credit_score = rng.randint(610, 740)
                monthly_income = round_vnd(rng.randint(15, 45) * 1_000_000)
            elif profile == "STRUGGLING":
                credit_score = rng.randint(615, 720)
                monthly_income = round_vnd(rng.randint(16, 40) * 1_000_000)
            else:
                credit_score = rng.randint(625, 730)
                monthly_income = round_vnd(rng.randint(18, 45) * 1_000_000)

            if monthly_income >= 45_000_000:
                segment = "PRIORITY"
            elif monthly_income >= 25_000_000:
                segment = "AFFLUENT"
            else:
                segment = "MASS"

            # Phân phối trạng thái KYC thực tế: ~94% VERIFIED, ~3% PENDING, ~2% FROZEN, ~1% CLOSED
            kyc_roll = rng.random()
            if kyc_roll < 0.94:
                kyc_status = "VERIFIED"
            elif kyc_roll < 0.97:
                kyc_status = "PENDING"
            elif kyc_roll < 0.99:
                kyc_status = "FROZEN"
            else:
                kyc_status = "CLOSED"

            cust_rows.append(
                (
                    cif_number,
                    branch_id,
                    full_name,
                    dob,
                    gender,
                    national_id,
                    phone_number,
                    email,
                    segment,
                    credit_score,
                    1,
                    kyc_status,
                    business_date,
                )
            )
            meta_list.append(
                {
                    "seq": seq,
                    "branch_id": branch_id,
                    "province_code": province_code,
                    "credit_score": credit_score,
                    "monthly_income": monthly_income,
                    "profile": profile,
                    "default_after": default_after,
                    "kyc_status": kyc_status,
                }
            )

        inserted_customers = execute_values(
            cur,
            """
            INSERT INTO public.customers (
                cif_number, managing_branch_id, full_name, date_of_birth,
                gender, national_id, phone_number, email, customer_segment,
                credit_score, worst_debt_group, kyc_status, onboarding_business_date
            )
            VALUES %s
            RETURNING customer_id;
            """,
            cust_rows,
            fetch=True,
        )
        customer_ids = [row[0] for row in inserted_customers]

        addr_rows = []
        emp_rows = []
        assess_rows = []
        acct_rows = []
        behav_rows = []

        for cid, meta in zip(customer_ids, meta_list):
            street = f"Số {rng.randint(1, 350)} Đường {rng.choice(STREETS)}"
            addr_rows.append(
                (
                    cid,
                    "PERMANENT",
                    street,
                    rng.choice(WARDS),
                    rng.choice(DISTRICTS),
                    meta["province_code"],
                    True,
                )
            )
            # ~35% khách hàng có thêm địa chỉ tạm trú (RESIDENTIAL) hoặc cơ quan (WORKPLACE)
            if rng.random() < 0.35:
                extra_addr_type = rng.choice(["RESIDENTIAL", "WORKPLACE"])
                addr_rows.append(
                    (
                        cid,
                        extra_addr_type,
                        f"Tòa nhà {rng.randint(10, 99)} Đường {rng.choice(STREETS)}",
                        rng.choice(WARDS),
                        rng.choice(DISTRICTS),
                        meta["province_code"],
                        False,
                    )
                )

            comp_name, sector, title = rng.choice(COMPANIES)
            emp_roll = rng.random()
            if sector == "COMMERCE":
                emp_type = "SELF_EMPLOYED"
            elif emp_roll < 0.78:
                emp_type = "FULL_TIME"
            elif emp_roll < 0.96:
                emp_type = "CONTRACT"
            else:
                emp_type = "UNEMPLOYED"
                comp_name = "Lao động tự do / Chờ việc"
                title = "Không có"

            emp_rows.append(
                (
                    cid,
                    comp_name,
                    sector,
                    title,
                    emp_type,
                    meta["monthly_income"] if emp_type != "UNEMPLOYED" else 0,
                    rng.randint(1, 15),
                    True,
                )
            )

            officers = officer_map.get(meta["branch_id"], [None])
            staff_id = rng.choice(officers)
            risk_grade = map_score_to_risk_grade(meta["credit_score"])
            assess_rows.append(
                (
                    cid,
                    staff_id,
                    business_date,
                    meta["credit_score"],
                    risk_grade,
                    0.00,
                    meta["monthly_income"] * 10,
                    "ONBOARDING",
                )
            )

            # Phân phối loại tài khoản (SALARY_ACCOUNT, CASA_INDIVIDUAL, DISBURSEMENT_ESCROW)
            acct_type_roll = rng.random()
            if acct_type_roll < 0.55:
                acct_type = "SALARY_ACCOUNT"
            elif acct_type_roll < 0.90:
                acct_type = "CASA_INDIVIDUAL"
            else:
                acct_type = "DISBURSEMENT_ESCROW"

            # Trạng thái tài khoản đồng bộ với trạng thái KYC và hành vi sử dụng
            if meta["kyc_status"] == "FROZEN":
                acct_status = "BLOCKED"
            elif meta["kyc_status"] == "CLOSED":
                acct_status = "CLOSED"
            elif rng.random() < 0.03:
                acct_status = "DORMANT"
            else:
                acct_status = "ACTIVE"

            init_balance = round_vnd(meta["monthly_income"] * rng.uniform(0.8, 2.2))
            acct_no = f"10{meta['branch_id']:02d}{cid:08d}"
            acct_rows.append(
                (
                    acct_no,
                    cid,
                    meta["branch_id"],
                    acct_type,
                    "VND",
                    init_balance,
                    0.00,
                    acct_status,
                    business_date,
                )
            )

            behav_rows.append(
                (
                    cid,
                    meta["profile"],
                    business_date,
                    meta["default_after"] if meta["profile"] == "DEFAULTER" else None,
                    rng.randint(5, 10),
                )
            )

        execute_values(
            cur,
            """
            INSERT INTO public.customer_addresses (
                customer_id, address_type, street_address, ward_commune,
                district, province_code, is_primary
            ) VALUES %s;
            """,
            addr_rows,
        )

        execute_values(
            cur,
            """
            INSERT INTO public.customer_employment (
                customer_id, company_name, industry_sector, position_title,
                employment_type, monthly_income, years_of_experience, is_current
            ) VALUES %s;
            """,
            emp_rows,
        )

        execute_values(
            cur,
            """
            INSERT INTO public.credit_assessments (
                customer_id, evaluated_by_staff_id, business_date, score,
                internal_risk_grade, dti_ratio, recommended_credit_limit, assessment_trigger
            ) VALUES %s;
            """,
            assess_rows,
        )

        inserted_accounts = execute_values(
            cur,
            """
            INSERT INTO public.accounts (
                account_number, customer_id, branch_id, account_type,
                currency, balance, hold_amount, status, opened_business_date
            ) VALUES %s
            RETURNING account_id, balance;
            """,
            acct_rows,
            fetch=True,
        )

        # Ghi nhận bút toán nạp tiền khởi tạo tài khoản để đảm bảo Bất biến #1
        # (accounts.balance == balance_after của giao dịch mới nhất)
        init_txn_rows = []
        for acct_id, init_bal in inserted_accounts:
            ref_no = make_txn_ref("INI", acct_id, business_date, 0, 1)
            init_txn_rows.append(
                (
                    ref_no,
                    acct_id,
                    None,
                    business_date,
                    "CASH_DEPOSIT",
                    None,
                    init_bal,
                    init_bal,
                    "BRANCH_COUNTER",
                    "Nạp tiền mở tài khoản thanh toán CASA",
                )
            )

        execute_values(
            cur,
            """
            INSERT INTO public.account_transactions (
                txn_ref_no, account_id, related_loan_id, business_date,
                txn_type, reversal_of_txn_id, amount, balance_after, channel, narrative
            ) VALUES %s;
            """,
            init_txn_rows,
        )

        execute_values(
            cur,
            """
            INSERT INTO sim_internal.customer_behavior (
                customer_id, behavior_profile, profile_updated_date,
                default_after_installment, payday_of_month
            ) VALUES %s;
            """,
            behav_rows,
        )

    return customer_ids
