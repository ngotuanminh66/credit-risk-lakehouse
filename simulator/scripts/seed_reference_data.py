"""
Script nạp dữ liệu tham chiếu (Seed Reference Data) cho Core Banking OLTP:
1. debt_group_rules (5 nhóm nợ theo chuẩn Thông tư 11/2021/TT-NHNN)
2. provinces (Danh mục Tỉnh/Thành phố tại Việt Nam)
3. branches (Danh mục Chi nhánh Ngân hàng)
4. loan_products (Danh mục Sản phẩm Tín dụng)
5. staff (Đội ngũ Cán bộ Ngân hàng ban đầu tại các chi nhánh)
"""

import os
import psycopg2
from psycopg2.extras import execute_values


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=os.getenv("DB_NAME", "core_banking"),
        user=os.getenv("DB_USER", "bank_admin"),
        password=os.getenv("DB_PASSWORD", "bank_password"),
    )


def seed_debt_group_rules(cur):
    """
    Nạp 5 nhóm nợ theo quy định phân loại nợ của NHNN:
    - Nhóm 1 (Nợ đủ tiêu chuẩn): DPD 0 - 9 ngày, dự phòng cụ thể 0%, is_npl = False
    - Nhóm 2 (Nợ cần chú ý): DPD 10 - 90 ngày, dự phòng cụ thể 5%, is_npl = False
    - Nhóm 3 (Nợ dưới tiêu chuẩn): DPD 91 - 180 ngày, dự phòng cụ thể 20%, is_npl = True
    - Nhóm 4 (Nợ nghi ngờ): DPD 181 - 360 ngày, dự phòng cụ thể 50%, is_npl = True
    - Nhóm 5 (Nợ có khả năng mất vốn): DPD > 360 ngày, dự phòng cụ thể 100%, is_npl = True
    """
    rules = [
        (1, "Nợ đủ tiêu chuẩn (Standard)", 0, 9, 0.00, False),
        (2, "Nợ cần chú ý (Special Mention)", 10, 90, 5.00, False),
        (3, "Nợ dưới tiêu chuẩn (Substandard)", 91, 180, 20.00, True),
        (4, "Nợ nghi ngờ (Doubtful)", 181, 360, 50.00, True),
        (5, "Nợ có khả năng mất vốn (Loss)", 361, 999999, 100.00, True),
    ]

    sql = """
        INSERT INTO public.debt_group_rules (
            group_code, group_name, min_dpd, max_dpd, specific_provision_rate, is_npl, updated_at
        )
        VALUES %s
        ON CONFLICT (group_code) DO UPDATE SET
            group_name = EXCLUDED.group_name,
            min_dpd = EXCLUDED.min_dpd,
            max_dpd = EXCLUDED.max_dpd,
            specific_provision_rate = EXCLUDED.specific_provision_rate,
            is_npl = EXCLUDED.is_npl,
            updated_at = CURRENT_TIMESTAMP;
    """
    execute_values(
        cur,
        sql,
        rules,
        template="(%s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)",
    )
    print(f"[SEED] Đã nạp {len(rules)} bản ghi vào bảng public.debt_group_rules.")


def seed_provinces(cur):
    """Nạp danh mục Tỉnh/Thành phố trọng điểm tại 3 miền."""
    provinces = [
        ("VN-HN", "Thành phố Hà Nội", "MIEN_BAC", True),
        ("VN-HP", "Thành phố Hải Phòng", "MIEN_BAC", True),
        ("VN-QN", "Tỉnh Quảng Ninh", "MIEN_BAC", False),
        ("VN-BN", "Tỉnh Bắc Ninh", "MIEN_BAC", False),
        ("VN-HD", "Tỉnh Hải Dương", "MIEN_BAC", False),
        ("VN-TN", "Tỉnh Thái Nguyên", "MIEN_BAC", False),
        ("VN-VP", "Tỉnh Vĩnh Phúc", "MIEN_BAC", False),
        ("VN-DN", "Thành phố Đà Nẵng", "MIEN_TRUNG", True),
        ("VN-HUE", "Thành phố Huế", "MIEN_TRUNG", True),
        ("VN-NA", "Tỉnh Nghệ An", "MIEN_TRUNG", False),
        ("VN-TH", "Tỉnh Thanh Hóa", "MIEN_TRUNG", False),
        ("VN-KH", "Tỉnh Khánh Hòa", "MIEN_TRUNG", False),
        ("VN-BDI", "Tỉnh Bình Định", "MIEN_TRUNG", False),
        ("VN-DL", "Tỉnh Đắk Lắk", "MIEN_TRUNG", False),
        ("VN-SG", "Thành phố Hồ Chí Minh", "MIEN_NAM", True),
        ("VN-CT", "Thành phố Cần Thơ", "MIEN_NAM", True),
        ("VN-BD", "Tỉnh Bình Dương", "MIEN_NAM", False),
        ("VN-DNA", "Tỉnh Đồng Nai", "MIEN_NAM", False),
        ("VN-VT", "Tỉnh Bà Rịa - Vũng Tàu", "MIEN_NAM", False),
        ("VN-LA", "Tỉnh Long An", "MIEN_NAM", False),
    ]

    sql = """
        INSERT INTO public.provinces (
            province_code, province_name, region, is_municipality, updated_at
        )
        VALUES %s
        ON CONFLICT (province_code) DO UPDATE SET
            province_name = EXCLUDED.province_name,
            region = EXCLUDED.region,
            is_municipality = EXCLUDED.is_municipality,
            updated_at = CURRENT_TIMESTAMP;
    """
    execute_values(
        cur,
        sql,
        provinces,
        template="(%s, %s, %s, %s, CURRENT_TIMESTAMP)",
    )
    print(f"[SEED] Đã nạp {len(provinces)} bản ghi vào bảng public.provinces.")


def seed_branches(cur):
    """Nạp danh mục Chi nhánh Ngân hàng."""
    branches = [
        ("BR-HN-HO", "Chi nhánh Hội sở Bắc Hà Nội", "VN-HN", "198 Trần Quang Khải, Hoàn Kiếm, Hà Nội"),
        ("BR-HN-CG", "Chi nhánh Cầu Giấy", "VN-HN", "241 Xuân Thủy, Cầu Giấy, Hà Nội"),
        ("BR-HN-TX", "Chi nhánh Thanh Xuân", "VN-HN", "85 Lê Văn Lương, Thanh Xuân, Hà Nội"),
        ("BR-HP-01", "Chi nhánh Hải Phòng", "VN-HP", "12 Điện Biên Phủ, Ngô Quyền, Hải Phòng"),
        ("BR-QN-01", "Chi nhánh Quảng Ninh", "VN-QN", "158 Lê Thánh Tông, Hạ Long, Quảng Ninh"),
        ("BR-BN-01", "Chi nhánh Bắc Ninh", "VN-BN", "22 Lý Thái Tổ, TP. Bắc Ninh, Bắc Ninh"),
        ("BR-DN-01", "Chi nhánh Đà Nẵng", "VN-DN", "74 Bạch Đằng, Hải Châu, Đà Nẵng"),
        ("BR-NA-01", "Chi nhánh Nghệ An", "VN-NA", "45 Quang Trung, TP. Vinh, Nghệ An"),
        ("BR-KH-01", "Chi nhánh Khánh Hòa", "VN-KH", "102 Trần Phú, Nha Trang, Khánh Hòa"),
        ("BR-SG-Q1", "Chi nhánh Sài Gòn Quận 1", "VN-SG", "55 Nguyễn Huệ, Quận 1, TP. Hồ Chí Minh"),
        ("BR-SG-TB", "Chi nhánh Tân Bình", "VN-SG", "320 Cộng Hòa, Tân Bình, TP. Hồ Chí Minh"),
        ("BR-SG-TD", "Chi nhánh Thủ Đức", "VN-SG", "128 Võ Văn Ngân, TP. Thủ Đức, TP. Hồ Chí Minh"),
        ("BR-BD-01", "Chi nhánh Bình Dương", "VN-BD", "210 Đại lộ Bình Dương, Thủ Dầu Một, Bình Dương"),
        ("BR-DNA-01", "Chi nhánh Đồng Nai", "VN-DNA", "96 Phạm Văn Thuận, Biên Hòa, Đồng Nai"),
        ("BR-CT-01", "Chi nhánh Cần Thơ", "VN-CT", "18 Đại lộ Hòa Bình, Ninh Kiều, Cần Thơ"),
    ]

    sql = """
        INSERT INTO public.branches (
            branch_code, branch_name, province_code, address, is_active
        )
        VALUES %s
        ON CONFLICT (branch_code) DO UPDATE SET
            branch_name = EXCLUDED.branch_name,
            province_code = EXCLUDED.province_code,
            address = EXCLUDED.address,
            updated_at = CURRENT_TIMESTAMP;
    """
    execute_values(
        cur,
        sql,
        branches,
        template="(%s, %s, %s, %s, TRUE)",
    )
    print(f"[SEED] Đã nạp {len(branches)} bản ghi vào bảng public.branches.")


def seed_loan_products(cur):
    """Nạp danh mục Sản phẩm Tín dụng (kèm phương thức trả nợ ANNUITY / EQUAL_PRINCIPAL)."""
    products = [
        (
            "PRD-CONS-UNSEC-01",
            "Vay Tiêu dùng Tín chấp Linh hoạt",
            "UNSECURED_CONSUMER",
            "ANNUITY",
            24.00,
            150.00,
            6,
            36,
            False,
            0.75,
        ),
        (
            "PRD-CONS-SALARY-02",
            "Vay Tín chấp Theo Lương Ưu đãi",
            "UNSECURED_CONSUMER",
            "ANNUITY",
            18.00,
            150.00,
            6,
            48,
            False,
            0.75,
        ),
        (
            "PRD-MORTGAGE-HOME-01",
            "Vay Mua Nhà Đất An Cư",
            "MORTGAGE",
            "EQUAL_PRINCIPAL",
            9.50,
            150.00,
            24,
            240,
            True,
            0.75,
        ),
        (
            "PRD-MORTGAGE-APT-02",
            "Vay Mua Căn Hộ Chung Cư",
            "MORTGAGE",
            "EQUAL_PRINCIPAL",
            10.20,
            150.00,
            24,
            180,
            True,
            0.75,
        ),
        (
            "PRD-AUTO-NEW-01",
            "Vay Mua Ô Tô Mới",
            "AUTO_LOAN",
            "ANNUITY",
            11.50,
            150.00,
            12,
            84,
            True,
            0.75,
        ),
        (
            "PRD-BIZ-HOUSEHOLD-01",
            "Vay Bổ Sung Vốn Kinh Doanh Hộ Cá Thể",
            "BUSINESS_HOUSEHOLD",
            "EQUAL_PRINCIPAL",
            12.00,
            150.00,
            6,
            60,
            True,
            0.75,
        ),
    ]

    sql = """
        INSERT INTO public.loan_products (
            product_code, product_name, loan_category, repayment_method,
            base_interest_rate, overdue_penalty_rate, min_tenure_months,
            max_tenure_months, requires_collateral, general_provision_rate, is_active
        )
        VALUES %s
        ON CONFLICT (product_code) DO UPDATE SET
            product_name = EXCLUDED.product_name,
            loan_category = EXCLUDED.loan_category,
            repayment_method = EXCLUDED.repayment_method,
            base_interest_rate = EXCLUDED.base_interest_rate,
            overdue_penalty_rate = EXCLUDED.overdue_penalty_rate,
            min_tenure_months = EXCLUDED.min_tenure_months,
            max_tenure_months = EXCLUDED.max_tenure_months,
            requires_collateral = EXCLUDED.requires_collateral,
            general_provision_rate = EXCLUDED.general_provision_rate,
            updated_at = CURRENT_TIMESTAMP;
    """
    execute_values(
        cur,
        sql,
        products,
        template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, TRUE)",
    )
    print(f"[SEED] Đã nạp {len(products)} bản ghi vào bảng public.loan_products.")


def seed_initial_staff(cur):
    """Nạp đội ngũ cán bộ ngân hàng mẫu cho mỗi chi nhánh (4 vai trò/chi nhánh)."""
    cur.execute("SELECT branch_id, branch_code FROM public.branches ORDER BY branch_id;")
    branches = cur.fetchall()

    roles = [
        ("CREDIT_OFFICER", "Chuyên viên Tín dụng"),
        ("RISK_APPROVER", "Chuyên viên Phê duyệt Rủi ro"),
        ("COLLECTION_SPECIALIST", "Chuyên viên Thu hồi nợ"),
        ("BRANCH_MANAGER", "Giám đốc Chi nhánh"),
    ]

    staff_rows = []
    for branch_id, branch_code in branches:
        for idx, (role_code, role_vn) in enumerate(roles, start=1):
            emp_code = f"EMP-{branch_code.replace('BR-', '')}-{idx:02d}"
            full_name = f"{role_vn} - {branch_code}"
            phone = f"09{branch_id:02d}{idx:02d}8899"
            email = f"{emp_code.lower().replace('-', '.')}@bank.vn"
            staff_rows.append((emp_code, branch_id, full_name, phone, email, role_code, "ACTIVE", "2023-01-15"))

        # Bổ sung thêm nhân sự trạng thái ON_LEAVE và TERMINATED ở một số chi nhánh để đủ trạng thái thực tế
        if branch_id % 3 == 0:
            emp_leave = f"EMP-{branch_code.replace('BR-', '')}-05"
            staff_rows.append(
                (
                    emp_leave,
                    branch_id,
                    f"Chuyên viên Tín dụng (Nghỉ phép) - {branch_code}",
                    f"09{branch_id:02d}058899",
                    f"{emp_leave.lower().replace('-', '.')}@bank.vn",
                    "CREDIT_OFFICER",
                    "ON_LEAVE",
                    "2022-06-10",
                )
            )
        if branch_id % 5 == 0:
            emp_term = f"EMP-{branch_code.replace('BR-', '')}-06"
            staff_rows.append(
                (
                    emp_term,
                    branch_id,
                    f"Chuyên viên Thu hồi nợ (Đã nghỉ việc) - {branch_code}",
                    f"09{branch_id:02d}068899",
                    f"{emp_term.lower().replace('-', '.')}@bank.vn",
                    "COLLECTION_SPECIALIST",
                    "TERMINATED",
                    "2021-03-01",
                )
            )

    sql = """
        INSERT INTO public.staff (
            employee_code, branch_id, full_name, phone_number, email, role_code, status, hired_date
        )
        VALUES %s
        ON CONFLICT (employee_code) DO UPDATE SET
            branch_id = EXCLUDED.branch_id,
            role_code = EXCLUDED.role_code,
            status = EXCLUDED.status,
            updated_at = CURRENT_TIMESTAMP;
    """
    execute_values(
        cur,
        sql,
        staff_rows,
        template="(%s, %s, %s, %s, %s, %s, %s, %s)",
    )
    print(f"[SEED] Đã nạp {len(staff_rows)} bản ghi vào bảng public.staff.")


def ensure_reference_data_seeded():
    """
    Kiểm tra nếu 5 bảng tham chiếu đã có dữ liệu thì bỏ qua,
    tránh ghi đè updated_at gây nhiễu CDC mỗi lần chạy `run`.
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM public.debt_group_rules;")
            if int(cur.fetchone()[0]) >= 5:
                return False
        with conn:
            with conn.cursor() as cur:
                seed_debt_group_rules(cur)
                seed_provinces(cur)
                seed_branches(cur)
                seed_loan_products(cur)
                seed_initial_staff(cur)
        print("[SEED] Đã khởi tạo dữ liệu danh mục tham chiếu lần đầu.")
        return True
    finally:
        conn.close()


def main():
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                seed_debt_group_rules(cur)
                seed_provinces(cur)
                seed_branches(cur)
                seed_loan_products(cur)
                seed_initial_staff(cur)
        print("[SUCCESS] Hoàn tất nạp toàn bộ dữ liệu danh mục tham chiếu!")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

