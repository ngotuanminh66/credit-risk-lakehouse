-- ============================================================================
-- MÔ TẢ: Tự động tạo User bank_admin
-- ============================================================================
SET client_encoding = 'UTF8';

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bank_admin') THEN
        CREATE USER bank_admin WITH PASSWORD 'bank_password' REPLICATION;
    END IF;
END
$$;

SELECT 'CREATE DATABASE core_banking OWNER bank_admin'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'core_banking')\gexec

GRANT ALL PRIVILEGES ON DATABASE core_banking TO bank_admin;

-- ============================================================================
\connect core_banking bank_admin
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
-- ============================================================================
-- 0. BẢNG TRẠNG THÁI HỆ THỐNG & NGÀY HẠCH TOÁN (SYSTEM STATE SINGLETON)
-- ============================================================================
CREATE TABLE IF NOT EXISTS public.system_state (
    state_id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (state_id = 1),
    current_business_date DATE NOT NULL,
    previous_business_date DATE NOT NULL,
    system_status VARCHAR(20) NOT NULL DEFAULT 'OPEN'
        CHECK (system_status IN ('OPEN', 'COB_RUNNING', 'CLOSED')),
    cob_sequence_no BIGINT NOT NULL DEFAULT 1, -- Số thứ tự chuỗi Close Of Business
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Khởi tạo ngày hạch toán bắt đầu (nếu chưa có)
INSERT INTO public.system_state (state_id, current_business_date, previous_business_date, system_status, cob_sequence_no)
VALUES (1, '2026-01-01', '2025-12-31', 'OPEN', 1)
ON CONFLICT (state_id) DO NOTHING;

-- Hàm tiện ích lấy ngày hạch toán hiện tại làm DEFAULT cho các bảng sổ cái
CREATE OR REPLACE FUNCTION public.fn_current_business_date()
RETURNS DATE LANGUAGE sql STABLE AS $$
    SELECT current_business_date FROM public.system_state WHERE state_id = 1;
$$;

-- ============================================================================
-- NHÓM DANH MỤC THAM CHIẾU (FULL RELOAD TABLES)
-- ============================================================================

-- 1. Bảng Danh mục Tỉnh/Thành phố (PROVINCES)
CREATE TABLE IF NOT EXISTS public.provinces (
    province_code VARCHAR(10) PRIMARY KEY,
    province_name VARCHAR(100) NOT NULL,
    region VARCHAR(20) NOT NULL CHECK (region IN ('MIEN_BAC', 'MIEN_TRUNG', 'MIEN_NAM')),
    is_municipality BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 2. Bảng Quy tắc Phân loại Nhóm nợ NHNN (DEBT_GROUP_RULES)
CREATE TABLE IF NOT EXISTS public.debt_group_rules (
    group_code SMALLINT PRIMARY KEY CHECK (group_code BETWEEN 1 AND 5),
    group_name VARCHAR(60) NOT NULL,
    min_dpd INT NOT NULL CHECK (min_dpd >= 0), -- Số ngày quá hạn nhỏ nhất (Days Past Due)
    max_dpd INT CHECK (max_dpd >= min_dpd), -- Số ngày quá hạn lớn nhất
    specific_provision_rate NUMERIC(5, 2) NOT NULL, -- Tỷ lệ dự phòng cụ thể: 0%, 5%, 20%, 50%, 100%
    is_npl BOOLEAN NOT NULL DEFAULT FALSE,          -- TRUE đối với nhóm 3, 4, 5 (Nợ xấu)
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 3. Bảng Chi nhánh Ngân hàng (BRANCHES)
CREATE TABLE IF NOT EXISTS public.branches (
    branch_id SMALLSERIAL PRIMARY KEY,
    branch_code VARCHAR(15) UNIQUE NOT NULL,
    branch_name VARCHAR(120) NOT NULL,
    province_code VARCHAR(10) NOT NULL REFERENCES public.provinces(province_code),
    address TEXT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 4. Bảng Danh mục Sản phẩm Tín dụng (LOAN_PRODUCTS)
CREATE TABLE IF NOT EXISTS public.loan_products (
    product_id SMALLSERIAL PRIMARY KEY,
    product_code VARCHAR(20) UNIQUE NOT NULL,
    product_name VARCHAR(120) NOT NULL,
    loan_category VARCHAR(30) NOT NULL
        CHECK (loan_category IN ('UNSECURED_CONSUMER', 'MORTGAGE', 'AUTO_LOAN', 'BUSINESS_HOUSEHOLD')), --UNSECURED_CONSUMER: Vay tiêu dùng tín chấp | MORTGAGE: Vay mua nhà | AUTO_LOAN: Vay mua ô tô | BUSINESS_HOUSEHOLD: Vay sản xuất kinh doanh hộ cá thể
    repayment_method VARCHAR(20) NOT NULL DEFAULT 'ANNUITY'
        CHECK (repayment_method IN ('ANNUITY', 'EQUAL_PRINCIPAL')), -- ANNUITY: Trả góp đều | EQUAL_PRINCIPAL: Gốc đều lãi giảm dần
    base_interest_rate NUMERIC(5, 2) NOT NULL,      -- Lãi suất trong hạn (%/năm)
    overdue_penalty_rate NUMERIC(5, 2) NOT NULL DEFAULT 150.00, -- Tỷ lệ phạt quá hạn (150% lãi trong hạn)
    min_tenure_months SMALLINT NOT NULL DEFAULT 6, -- Kỳ hạn tối thiểu
    max_tenure_months SMALLINT NOT NULL, -- Kỳ hạn tối đa
    requires_collateral BOOLEAN NOT NULL DEFAULT FALSE, -- Yêu cầu tài sản thế chấp
    general_provision_rate NUMERIC(5, 2) NOT NULL DEFAULT 0.75, -- Tỉ lệ dự phòng chung 0.75% theo TT11/NHNN
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- NHÓM NHÂN SỰ, KHÁCH HÀNG & TÀI KHOẢN (LOG-BASED CDC TABLES)
-- ============================================================================

-- 5. Bảng Cán bộ Ngân hàng (STAFF)
CREATE TABLE IF NOT EXISTS public.staff (
    staff_id BIGSERIAL PRIMARY KEY,
    employee_code VARCHAR(20) UNIQUE NOT NULL,
    branch_id SMALLINT NOT NULL REFERENCES public.branches(branch_id),
    full_name VARCHAR(100) NOT NULL,
    phone_number VARCHAR(20) NOT NULL,
    email VARCHAR(100) NOT NULL,
    role_code VARCHAR(30) NOT NULL
        CHECK (role_code IN ('CREDIT_OFFICER', 'RISK_APPROVER', 'COLLECTION_SPECIALIST', 'BRANCH_MANAGER')),
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'ON_LEAVE', 'TERMINATED')),
    hired_date DATE NOT NULL DEFAULT CURRENT_DATE,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 6. Bảng Hồ sơ Định danh Khách hàng (CUSTOMERS - Hỗ trợ Hard Delete GDPR & kéo theo worst_debt_group)
CREATE TABLE IF NOT EXISTS public.customers (
    customer_id BIGSERIAL PRIMARY KEY,
    cif_number VARCHAR(20) UNIQUE NOT NULL,
    managing_branch_id SMALLINT NOT NULL REFERENCES public.branches(branch_id),
    full_name VARCHAR(100) NOT NULL,
    date_of_birth DATE NOT NULL,
    gender VARCHAR(10) CHECK (gender IN ('MALE', 'FEMALE', 'OTHER')),
    national_id VARCHAR(20) UNIQUE NOT NULL,
    phone_number VARCHAR(20) NOT NULL,
    email VARCHAR(100),
    customer_segment VARCHAR(20) NOT NULL DEFAULT 'MASS'
        CHECK (customer_segment IN ('MASS', 'AFFLUENT', 'PRIORITY')), -- MASS: Khách hàng đại chúng | AFFLUENT: Khách hàng ưu tiên | PRIORITY: Khách hàng ưu tiên cao cấp
    credit_score SMALLINT NOT NULL DEFAULT 550 CHECK (credit_score BETWEEN 300 AND 850),
    worst_debt_group SMALLINT NOT NULL DEFAULT 1 REFERENCES public.debt_group_rules(group_code), -- Nhóm nợ xấu cao nhất
    kyc_status VARCHAR(20) NOT NULL DEFAULT 'VERIFIED'
        CHECK (kyc_status IN ('PENDING', 'VERIFIED', 'FROZEN', 'CLOSED')),
    onboarding_business_date DATE NOT NULL DEFAULT public.fn_current_business_date(), -- Ngày KH được ghi nhận vào hệ thống
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 7. Bảng Địa chỉ Khách hàng (CUSTOMER_ADDRESSES)
CREATE TABLE IF NOT EXISTS public.customer_addresses (
    address_id BIGSERIAL PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES public.customers(customer_id) ON DELETE CASCADE,
    address_type VARCHAR(20) NOT NULL CHECK (address_type IN ('PERMANENT', 'RESIDENTIAL', 'WORKPLACE')), --PERMANENT: Thường trú | RESIDENTIAL: Tạm trú | WORKPLACE: Công ty
    street_address TEXT NOT NULL,
    ward_commune VARCHAR(80), -- Phường, xã
    district VARCHAR(80) NOT NULL, -- Quận, huyện
    province_code VARCHAR(10) NOT NULL REFERENCES public.provinces(province_code),
    is_primary BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 8. Bảng Nghề nghiệp & Thu nhập Khách hàng (CUSTOMER_EMPLOYMENT)
CREATE TABLE IF NOT EXISTS public.customer_employment (
    employment_id BIGSERIAL PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES public.customers(customer_id) ON DELETE CASCADE,
    company_name VARCHAR(150) NOT NULL,
    industry_sector VARCHAR(60) NOT NULL, -- Lĩnh vực nghề nghiệp
    position_title VARCHAR(80) NOT NULL,
    employment_type VARCHAR(30) NOT NULL DEFAULT 'FULL_TIME'
        CHECK (employment_type IN ('FULL_TIME', 'CONTRACT', 'SELF_EMPLOYED', 'UNEMPLOYED')),
    monthly_income NUMERIC(18, 2) NOT NULL CHECK (monthly_income >= 0),
    years_of_experience SMALLINT NOT NULL DEFAULT 1,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 9. Bảng Lịch sử Thẩm định & Chấm điểm Tín dụng (CREDIT_ASSESSMENTS)
CREATE TABLE IF NOT EXISTS public.credit_assessments (
    assessment_id BIGSERIAL PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES public.customers(customer_id) ON DELETE CASCADE,
    evaluated_by_staff_id BIGINT REFERENCES public.staff(staff_id), -- Nhân viên đánh giá
    business_date DATE NOT NULL DEFAULT public.fn_current_business_date(), -- Ngày đánh giá
    score SMALLINT NOT NULL CHECK (score BETWEEN 300 AND 850),
    internal_risk_grade VARCHAR(10) NOT NULL -- Mức độ rủi ro nội bộ
        CHECK (internal_risk_grade IN ('AAA', 'AA', 'A', 'BBB', 'BB', 'B', 'CCC', 'D')),
    dti_ratio NUMERIC(5, 2) NOT NULL,               -- Tỷ lệ trả nợ trên thu nhập (%)
    recommended_credit_limit NUMERIC(18, 2) NOT NULL, -- Hạn mức tín dụng được đề xuất
    assessment_trigger VARCHAR(40) NOT NULL -- Yếu tốc kích hoạt đánh giá: ONBOARDING - Lần đầu, LOAN_APPLICATION - Hồ sơ vay, PERIODIC_REVIEW - Rà soát định kỳ, COB_DPD_DOWNGRADE - Giảm hạng nợ xấu
        CHECK (assessment_trigger IN ('ONBOARDING', 'LOAN_APPLICATION', 'PERIODIC_REVIEW', 'COB_DPD_DOWNGRADE')),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 10. Bảng Tài khoản Thanh toán CASA (ACCOUNTS)
CREATE TABLE IF NOT EXISTS public.accounts (
    account_id BIGSERIAL PRIMARY KEY,
    account_number VARCHAR(20) UNIQUE NOT NULL,
    customer_id BIGINT NOT NULL REFERENCES public.customers(customer_id) ON DELETE CASCADE,
    branch_id SMALLINT NOT NULL REFERENCES public.branches(branch_id),
    account_type VARCHAR(20) NOT NULL DEFAULT 'CASA_INDIVIDUAL' -- CASA_INDIVIDUAL: TK CASA cá nhân | SALARY_ACCOUNT: TK lương | DISBURSEMENT_ESCROW: TK giải ngân
        CHECK (account_type IN ('CASA_INDIVIDUAL', 'SALARY_ACCOUNT', 'DISBURSEMENT_ESCROW')),
    currency VARCHAR(3) NOT NULL DEFAULT 'VND',
    balance NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
    hold_amount NUMERIC(18, 2) NOT NULL DEFAULT 0.00, -- Số tiền bị đóng băng/phong tỏa
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE'
        CHECK (status IN ('ACTIVE', 'DORMANT', 'BLOCKED', 'CLOSED')),
    opened_business_date DATE NOT NULL DEFAULT public.fn_current_business_date(), -- Ngày mở tài khoản
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- NHÓM KHOẢN VAY, TÀI SẢN ĐẢM BẢO & THU HỒI NỢ (CDC TABLES)
-- ============================================================================

-- 11. Bảng Hồ sơ Đăng ký Vay (LOAN_APPLICATIONS)
CREATE TABLE IF NOT EXISTS public.loan_applications (
    application_id BIGSERIAL PRIMARY KEY,
    application_no VARCHAR(30) UNIQUE NOT NULL,
    customer_id BIGINT NOT NULL REFERENCES public.customers(customer_id),
    product_id SMALLINT NOT NULL REFERENCES public.loan_products(product_id),
    branch_id SMALLINT NOT NULL REFERENCES public.branches(branch_id),
    credit_officer_id BIGINT NOT NULL REFERENCES public.staff(staff_id), -- Nhân viên phụ trách
    approver_staff_id BIGINT REFERENCES public.staff(staff_id), -- Nhân viên phê duyệt
    requested_amount NUMERIC(18, 2) NOT NULL CHECK (requested_amount > 0), -- Số tiền yêu cầu
    approved_amount NUMERIC(18, 2) CHECK (approved_amount >= 0), -- Số tiền duyệt
    requested_tenure_months SMALLINT NOT NULL, -- Số tháng vay yêu cầu
    loan_purpose VARCHAR(100) NOT NULL, -- Mục đích vay
    status VARCHAR(25) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'UNDER_REVIEW', 'APPROVED', 'REJECTED', 'DISBURSED', 'CANCELLED')),
    applied_business_date DATE NOT NULL DEFAULT public.fn_current_business_date(), -- Ngày nộp hồ sơ
    decision_business_date DATE, -- Ngày chấp thuận
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 12. Bảng Hợp đồng Tín dụng (LOAN_CONTRACTS)
-- Lưu rõ cả tài khoản nhận giải ngân (disbursement_account_id) và tài khoản trích thu nợ (repayment_account_id)
CREATE TABLE IF NOT EXISTS public.loan_contracts (
    loan_id BIGSERIAL PRIMARY KEY,
    contract_no VARCHAR(30) UNIQUE NOT NULL,
    application_id BIGINT UNIQUE NOT NULL REFERENCES public.loan_applications(application_id),
    customer_id BIGINT NOT NULL REFERENCES public.customers(customer_id),
    product_id SMALLINT NOT NULL REFERENCES public.loan_products(product_id),
    branch_id SMALLINT NOT NULL REFERENCES public.branches(branch_id),
    disbursement_account_id BIGINT NOT NULL REFERENCES public.accounts(account_id), -- Tài khoản nhận giải ngân
    repayment_account_id BIGINT NOT NULL REFERENCES public.accounts(account_id), -- Tài khoản trích thu nợ
    disbursed_amount NUMERIC(18, 2) NOT NULL CHECK (disbursed_amount > 0), -- Số tiền giải ngân
    outstanding_principal NUMERIC(18, 2) NOT NULL CHECK (outstanding_principal >= 0), -- Nợ gốc
    accrued_interest NUMERIC(18, 2) NOT NULL DEFAULT 0.00, -- Lãi tích lũy
    annual_interest_rate NUMERIC(5, 2) NOT NULL, -- Lãi suất hàng năm
    tenure_months SMALLINT NOT NULL, -- Số tháng vay
    disbursement_business_date DATE NOT NULL DEFAULT public.fn_current_business_date(), -- Ngày giải ngân
    maturity_date DATE NOT NULL, -- Ngày đáo hạn
    days_past_due INT NOT NULL DEFAULT 0 CHECK (days_past_due >= 0),
    debt_group SMALLINT NOT NULL DEFAULT 1 REFERENCES public.debt_group_rules(group_code),
    status VARCHAR(25) NOT NULL DEFAULT 'ACTIVE'
        CHECK (status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED', 'CLOSED', 'WRITTEN_OFF')),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- NHÓM LỊCH TRẢ NỢ & SỔ CÁI GIAO DỊCH BẤT BIẾN (INCREMENTAL TABLES)
-- ============================================================================

-- 13. Bảng Sổ phụ Giao dịch Tài khoản CASA (ACCOUNT_TRANSACTIONS - Append-Only Ledger)
-- Có related_loan_id nối trực tiếp về LOAN_CONTRACTS để đối soát tiền giải ngân và tiền trích thu nợ
CREATE TABLE IF NOT EXISTS public.account_transactions (
    txn_id BIGSERIAL PRIMARY KEY,
    txn_ref_no VARCHAR(40) UNIQUE NOT NULL,
    account_id BIGINT NOT NULL REFERENCES public.accounts(account_id),
    related_loan_id BIGINT REFERENCES public.loan_contracts(loan_id),
    business_date DATE NOT NULL DEFAULT public.fn_current_business_date(), -- Ngày thực hiện giao dịch
    txn_type VARCHAR(30) NOT NULL -- LOAN_REPAYMENT_DEBIT: ghi nợ trả nợ vay
        CHECK (txn_type IN ('CASH_DEPOSIT', 'SALARY_CREDIT', 'LOAN_DISBURSEMENT', 'LOAN_REPAYMENT_DEBIT', 'REVERSAL')),
    reversal_of_txn_id BIGINT REFERENCES public.account_transactions(txn_id),
    amount NUMERIC(18, 2) NOT NULL CHECK (amount <> 0), -- Dương: ghi Có (Credit), Âm: ghi Nợ (Debit)
    balance_after NUMERIC(18, 2) NOT NULL,
    channel VARCHAR(30) NOT NULL DEFAULT 'CORE_SYSTEM'
        CHECK (channel IN ('CORE_SYSTEM', 'AUTO_DEBIT_COB', 'MOBILE_BANKING', 'BRANCH_COUNTER', 'NAPAS_247')),
    narrative VARCHAR(200), -- Tin chuyển tiền
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Bổ sung cột disbursement_txn_id trên LOAN_CONTRACTS để hỗ trợ truy vết 2 chiều với ACCOUNT_TRANSACTIONS
ALTER TABLE public.loan_contracts
    ADD COLUMN IF NOT EXISTS disbursement_txn_id BIGINT REFERENCES public.account_transactions(txn_id);

-- 14. Bảng Kế hoạch / Lịch trả nợ theo Kỳ hạn (LOAN_SCHEDULES)
CREATE TABLE IF NOT EXISTS public.loan_schedules (
    schedule_id BIGSERIAL PRIMARY KEY,
    loan_id BIGINT NOT NULL REFERENCES public.loan_contracts(loan_id),
    installment_no SMALLINT NOT NULL CHECK (installment_no >= 1),
    due_date DATE NOT NULL, -- Ngày đến hạn
    principal_due NUMERIC(18, 2) NOT NULL CHECK (principal_due >= 0), -- Nợ gốc đến hạn
    interest_due NUMERIC(18, 2) NOT NULL CHECK (interest_due >= 0), -- Lãi đến hạn
    penalty_due NUMERIC(18, 2) NOT NULL DEFAULT 0.00 CHECK (penalty_due >= 0), -- Tiền phạt
    principal_paid NUMERIC(18, 2) NOT NULL DEFAULT 0.00 CHECK (principal_paid >= 0), -- Nợ đã thanh toán
    interest_paid NUMERIC(18, 2) NOT NULL DEFAULT 0.00 CHECK (interest_paid >= 0), -- Lãi đã thanh toán
    penalty_paid NUMERIC(18, 2) NOT NULL DEFAULT 0.00 CHECK (penalty_paid >= 0), -- Tiền phạt đã thanh toán
    paid_business_date DATE, -- Ngày thanh toán
    status VARCHAR(20) NOT NULL DEFAULT 'UNPAID' -- PARTIAL: một phần
        CHECK (status IN ('UNPAID', 'PARTIAL', 'PAID', 'OVERDUE')),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (loan_id, installment_no)
);

-- 15. Bảng Sổ cái Giao dịch Thu nợ Vay (LOAN_REPAYMENTS - Append-Only Ledger)
-- QUAN TRỌNG: account_txn_id KHÔNG đặt UNIQUE để 1 giao dịch trích nợ CASA có thể thanh toán cho nhiều kỳ (schedule_id)
-- schedule_id cho phép NULL đối với giao dịch EARLY_SETTLEMENT (tất toán sớm toàn bộ hợp đồng)
CREATE TABLE IF NOT EXISTS public.loan_repayments (
    repayment_id BIGSERIAL PRIMARY KEY,
    txn_ref_no VARCHAR(40) UNIQUE NOT NULL,
    loan_id BIGINT NOT NULL REFERENCES public.loan_contracts(loan_id),
    schedule_id BIGINT REFERENCES public.loan_schedules(schedule_id),
    account_txn_id BIGINT NOT NULL REFERENCES public.account_transactions(txn_id),
    business_date DATE NOT NULL DEFAULT public.fn_current_business_date(), -- Ngày ghi nhận
    txn_type VARCHAR(25) NOT NULL
        CHECK (txn_type IN ('SCHEDULED_PAYMENT', 'OVERDUE_SETTLEMENT', 'EARLY_SETTLEMENT', 'REVERSAL')),
    reversal_of_id BIGINT REFERENCES public.loan_repayments(repayment_id),
    principal_amount NUMERIC(18, 2) NOT NULL, -- Số tiền nợ gốc
    interest_amount NUMERIC(18, 2) NOT NULL, -- Số tiền lãi
    penalty_amount NUMERIC(18, 2) NOT NULL DEFAULT 0.00, -- Số tiền phạt
    amount NUMERIC(18, 2) NOT NULL
        CHECK (amount = principal_amount + interest_amount + penalty_amount AND amount <> 0), -- Tổng số tiền trích nợ
    payment_channel VARCHAR(30) NOT NULL
        CHECK (payment_channel IN ('AUTO_DEBIT', 'MOBILE_BANKING', 'BRANCH_COUNTER', 'CORE_ADJUSTMENT')),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT chk_repayment_schedule_required CHECK (
        schedule_id IS NOT NULL OR txn_type = 'EARLY_SETTLEMENT'
    ),
    CONSTRAINT chk_repayment_reversal_signs CHECK (
        (txn_type = 'REVERSAL' AND reversal_of_id IS NOT NULL AND principal_amount <= 0 AND interest_amount <= 0 AND penalty_amount <= 0 AND amount < 0)
        OR
        (txn_type <> 'REVERSAL' AND reversal_of_id IS NULL AND principal_amount >= 0 AND interest_amount >= 0 AND penalty_amount >= 0 AND amount > 0)
    )
);

-- 16. Bảng Tài sản Đảm bảo (COLLATERALS)
CREATE TABLE IF NOT EXISTS public.collaterals (
    collateral_id BIGSERIAL PRIMARY KEY,
    collateral_code VARCHAR(30) UNIQUE NOT NULL,
    loan_id BIGINT NOT NULL REFERENCES public.loan_contracts(loan_id),
    owner_customer_id BIGINT NOT NULL REFERENCES public.customers(customer_id),
    collateral_type VARCHAR(30) NOT NULL
        CHECK (collateral_type IN ('REAL_ESTATE', 'APARTMENT', 'AUTOMOBILE', 'SAVINGS_DEPOSIT')),
    province_code VARCHAR(10) REFERENCES public.provinces(province_code),
    appraised_value NUMERIC(18, 2) NOT NULL CHECK (appraised_value > 0), -- Giá trị định giá
    max_ltv_ratio NUMERIC(5, 2) NOT NULL DEFAULT 70.00,       -- Loan-to-Value tối đa (%)
    nhnn_deduction_rate NUMERIC(5, 2) NOT NULL DEFAULT 50.00, -- Tỷ lệ khấu trừ tối đa khi tính dự phòng cụ thể (%)
    last_valuation_business_date DATE NOT NULL DEFAULT public.fn_current_business_date(), -- Ngày định giá gần nhất
    status VARCHAR(20) NOT NULL DEFAULT 'PLEDGED' -- PLEDGED: Đã cam kết | REVALUED: Đánh giá | RELEASED: Phát hành | LIQUIDATED: Đã thanh lý 
        CHECK (status IN ('PLEDGED', 'REVALUED', 'RELEASED', 'LIQUIDATED')),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 17. Bảng Hồ sơ Thu hồi Nợ quá hạn (COLLECTION_CASES)
CREATE TABLE IF NOT EXISTS public.collection_cases (
    case_id BIGSERIAL PRIMARY KEY,
    loan_id BIGINT NOT NULL REFERENCES public.loan_contracts(loan_id),
    assigned_staff_id BIGINT NOT NULL REFERENCES public.staff(staff_id), -- Nhân viên thu hồi
    opened_business_date DATE NOT NULL DEFAULT public.fn_current_business_date(), -- Ngày mở hồ sơ
    stage VARCHAR(30) NOT NULL -- Giai đoạn: 
        CHECK (stage IN ('EARLY_REMINDER_SMS', 'CALL_COLLECTION', 'FIELD_VISIT', 'COLLATERAL_SEIZURE', 'LEGAL_LITIGATION')),
    dpd_at_opening INT NOT NULL, -- Số ngày trễ hạn từ lúc mở
    promised_to_pay_date DATE, -- Ngày hẹn thanh toán
    promised_amount NUMERIC(18, 2), -- Số tiền hẹn thanh toán
    resolution_status VARCHAR(25) NOT NULL DEFAULT 'OPEN'
        CHECK (resolution_status IN ('OPEN', 'PROMISE_KEPT', 'PROMISE_BROKEN', 'CURED', 'WRITTEN_OFF')),
    closed_business_date DATE, -- Ngày đóng hồ sơ
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- CẤU HÌNH DEBEZIUM CDC (REPLICA IDENTITY FULL CHO CÁC BẢNG CDC)
-- ============================================================================
ALTER TABLE public.system_state REPLICA IDENTITY FULL;
ALTER TABLE public.staff REPLICA IDENTITY FULL;
ALTER TABLE public.customers REPLICA IDENTITY FULL;
ALTER TABLE public.customer_addresses REPLICA IDENTITY FULL;
ALTER TABLE public.customer_employment REPLICA IDENTITY FULL;
ALTER TABLE public.credit_assessments REPLICA IDENTITY FULL;
ALTER TABLE public.accounts REPLICA IDENTITY FULL;
ALTER TABLE public.loan_applications REPLICA IDENTITY FULL;
ALTER TABLE public.loan_contracts REPLICA IDENTITY FULL;
ALTER TABLE public.collaterals REPLICA IDENTITY FULL;
ALTER TABLE public.collection_cases REPLICA IDENTITY FULL;

-- ============================================================================
-- HỆ THỐNG CHỈ MỤC (INDEXES) TỐI ƯU INCREMENTAL LOAD & ĐỐI SOÁT SỔ CÁI
-- ============================================================================
-- 1. Partial Unique Index: Đảm bảo mỗi hợp đồng chỉ có đúng 1 bút toán giải ngân gốc trên CASA
CREATE UNIQUE INDEX IF NOT EXISTS uq_account_txn_loan_disbursement
    ON public.account_transactions(related_loan_id)
    WHERE txn_type = 'LOAN_DISBURSEMENT' AND related_loan_id IS NOT NULL;

-- 2. Index cho luồng Incremental Load (Đọc theo khoảng thời gian thật + business_date)
CREATE INDEX IF NOT EXISTS idx_loan_schedules_updated_at ON public.loan_schedules(updated_at);
CREATE INDEX IF NOT EXISTS idx_loan_schedules_loan_status ON public.loan_schedules(loan_id, status, due_date);
CREATE INDEX IF NOT EXISTS idx_account_txns_created_at ON public.account_transactions(created_at);
CREATE INDEX IF NOT EXISTS idx_account_txns_business_date ON public.account_transactions(business_date, txn_type);
CREATE INDEX IF NOT EXISTS idx_loan_repayments_created_at ON public.loan_repayments(created_at);
CREATE INDEX IF NOT EXISTS idx_loan_repayments_business_date ON public.loan_repayments(business_date);

-- 3. Non-unique Index trên account_txn_id của loan_repayments phục vụ gom nhóm 1-N đối soát với CASA
CREATE INDEX IF NOT EXISTS idx_loan_repayments_account_txn_id ON public.loan_repayments(account_txn_id);

-- 4. Unique Partial Index chống đảo trùng (mỗi giao dịch gốc chỉ được đảo tối đa 1 lần)
CREATE UNIQUE INDEX IF NOT EXISTS uq_account_txn_reversal
    ON public.account_transactions(reversal_of_txn_id)
    WHERE reversal_of_txn_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_loan_repayment_reversal
    ON public.loan_repayments(reversal_of_id)
    WHERE reversal_of_id IS NOT NULL;

-- ============================================================================
-- GẮN NHÃN METADATA PII:HIGH & TẠO VIEW DANH MỤC HỆ THỐNG (v_pii_catalog)
-- ============================================================================
-- Bảng CUSTOMERS
COMMENT ON COLUMN public.customers.full_name IS 'PII:high';
COMMENT ON COLUMN public.customers.date_of_birth IS 'PII:high';
COMMENT ON COLUMN public.customers.national_id IS 'PII:high';
COMMENT ON COLUMN public.customers.phone_number IS 'PII:high';
COMMENT ON COLUMN public.customers.email IS 'PII:high';

-- Nhãn PII mở rộng trên các bảng: customer_addresses, customer_employment, staff
COMMENT ON COLUMN public.customer_addresses.street_address IS 'PII:high';
COMMENT ON COLUMN public.customer_employment.company_name IS 'PII:high';
COMMENT ON COLUMN public.staff.full_name IS 'PII:high';
COMMENT ON COLUMN public.staff.phone_number IS 'PII:high';
COMMENT ON COLUMN public.staff.email IS 'PII:high';

-- View truy vấn trực tiếp từ PostgreSQL System Catalogs để Spark đọc tự động ở tầng Processed
CREATE OR REPLACE VIEW public.v_pii_catalog AS
SELECT
    c.table_schema,
    c.table_name,
    c.column_name,
    c.data_type,
    pgd.description AS pii_tag,
    SPLIT_PART(pgd.description, ':', 2) AS sensitivity_level
FROM pg_catalog.pg_statio_all_tables st
JOIN pg_catalog.pg_description pgd
    ON pgd.objoid = st.relid
JOIN information_schema.columns c
    ON pgd.objsubid = c.ordinal_position
   AND c.table_schema = st.schemaname
   AND c.table_name = st.relname
WHERE st.schemaname = 'public'
  AND pgd.description LIKE 'PII:%'
ORDER BY c.table_name, c.ordinal_position;

-- ============================================================================
-- SCHEMA SIDECAR DÀNH RIÊNG CHO SIMULATOR (KHÔNG ĐƯA VÀO LUỒNG CDC / LAKEHOUSE)
-- ============================================================================
CREATE SCHEMA IF NOT EXISTS sim_internal;

-- 1. Hồ sơ hành vi ẩn của khách hàng
CREATE TABLE IF NOT EXISTS sim_internal.customer_behavior (
    customer_id BIGINT PRIMARY KEY,
    behavior_profile VARCHAR(25) NOT NULL
        CHECK (behavior_profile IN ('GOOD', 'OCCASIONAL_LATE', 'STRUGGLING', 'DEFAULTER')),
    profile_updated_date DATE NOT NULL,
    default_after_installment SMALLINT,
    payday_of_month SMALLINT NOT NULL DEFAULT 5 CHECK (payday_of_month BETWEEN 1 AND 28),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 2. Lịch sử chuyển đổi hồ sơ hành vi (Markov Chain)
CREATE TABLE IF NOT EXISTS sim_internal.behavior_history (
    history_id BIGSERIAL PRIMARY KEY,
    customer_id BIGINT NOT NULL,
    old_profile VARCHAR(25) NOT NULL,
    new_profile VARCHAR(25) NOT NULL,
    changed_business_date DATE NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- View alias trên public để truy vấn trực tiếp `sim_behavior_history` hoặc `sim_internal.behavior_history`
CREATE OR REPLACE VIEW public.sim_behavior_history AS
SELECT * FROM sim_internal.behavior_history;

-- 3. Hàng đợi sự kiện hẹn lịch (trả trễ, hứa trả nợ, tất toán...)
CREATE TABLE IF NOT EXISTS sim_internal.scheduled_events (
    event_id BIGSERIAL PRIMARY KEY,
    due_business_date DATE NOT NULL,
    event_type VARCHAR(30) NOT NULL
        CHECK (event_type IN ('DELAYED_REPAYMENT', 'PROMISE_CHECK', 'EARLY_SETTLEMENT')),
    loan_id BIGINT NOT NULL,
    schedule_id BIGINT,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'PROCESSED', 'CANCELLED')),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_sim_events_due_status
    ON sim_internal.scheduled_events(due_business_date, status);

-- 4. Bảng lưu trạng thái tạm dừng / tiếp tục theo từng giờ mô phỏng (Intraday Checkpoint)
CREATE TABLE IF NOT EXISTS sim_internal.runtime_checkpoint (
    checkpoint_id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (checkpoint_id = 1),
    business_date DATE NOT NULL,
    next_sim_hour SMALLINT NOT NULL DEFAULT 0 CHECK (next_sim_hour BETWEEN 0 AND 24),
    salaries_credited BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

