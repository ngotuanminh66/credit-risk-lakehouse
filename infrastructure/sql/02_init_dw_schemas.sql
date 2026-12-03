-- ============================================================================
SET client_encoding = 'UTF8';

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dw_admin') THEN
        CREATE USER dw_admin WITH PASSWORD 'dw_password';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_analyst_role') THEN
        CREATE ROLE bi_analyst_role NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'compliance_auditor_role') THEN
        CREATE ROLE compliance_auditor_role NOLOGIN;
    END IF;
END
$$;

SELECT 'CREATE DATABASE credit_dw OWNER dw_admin'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'credit_dw')\gexec

GRANT ALL PRIVILEGES ON DATABASE credit_dw TO dw_admin;

-- ============================================================================

\connect credit_dw dw_admin
-- ============================================================================
-- MÔ TẢ: Khởi tạo các Schema của Data Warehouse, bảng điều khiển ETL Control
--        và phân quyền truy cập dữ liệu nhạy cảm (RBAC Governance).
-- ============================================================================

SET client_encoding = 'UTF8';

-- 1. Khởi tạo các Schema theo kiến trúc tầng
CREATE SCHEMA IF NOT EXISTS etl_control AUTHORIZATION dw_admin;
CREATE SCHEMA IF NOT EXISTS staging AUTHORIZATION dw_admin;
CREATE SCHEMA IF NOT EXISTS pii_vault AUTHORIZATION dw_admin;
CREATE SCHEMA IF NOT EXISTS credit_marts AUTHORIZATION dw_admin;

-- 2. Bảng quản lý mốc xử lý (Watermark) cho từng bảng và từng chế độ
CREATE TABLE IF NOT EXISTS etl_control.watermark (
    table_name TEXT PRIMARY KEY,
    mode TEXT NOT NULL CHECK (mode IN ('cdc', 'incremental', 'full')),
    last_value TEXT NOT NULL,                -- LSN/offset với CDC, hoặc timestamp với Incremental
    last_business_date DATE,                 -- Ngày hạch toán gần nhất đã xử lý
    last_batch_id TEXT,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 3. Bảng nhật ký chạy Batch/Micro-batch của từng tầng
CREATE TABLE IF NOT EXISTS etl_control.batch_run_log (
    batch_id TEXT NOT NULL,
    table_name TEXT NOT NULL,
    layer TEXT NOT NULL CHECK (layer IN ('RAW', 'PROCESSED', 'STAGING', 'MARTS')),
    business_date DATE,
    rows_processed BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(20) NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    error_message TEXT,
    started_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMP,
    PRIMARY KEY (batch_id, table_name, layer)
);

-- 4. Bảng lưu kết quả Đối soát hằng đêm (Nightly Reconciliation Log theo business_date D-1)
CREATE TABLE IF NOT EXISTS etl_control.reconciliation_log (
    recon_id BIGSERIAL PRIMARY KEY,
    business_date DATE NOT NULL,
    table_name TEXT NOT NULL,
    window_days INT NOT NULL DEFAULT 7,
    source_row_count BIGINT NOT NULL,
    dw_row_count BIGINT NOT NULL,
    source_total_amount NUMERIC(18, 2),
    dw_total_amount NUMERIC(18, 2),
    hash_mismatch_count INT NOT NULL DEFAULT 0,
    mismatched_keys JSONB,                   -- Danh sách các khóa bị lệch mã băm
    status VARCHAR(20) NOT NULL CHECK (status IN ('PASSED', 'FAILED_REQUEUED')),
    checked_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 5. Bảng hàng đợi chứa các khóa bị lệch để job Incremental/CDC tự động trích xuất bù
CREATE TABLE IF NOT EXISTS etl_control.resync_queue (
    queue_id BIGSERIAL PRIMARY KEY,
    table_name TEXT NOT NULL,
    pk_value TEXT NOT NULL,
    reason VARCHAR(50) NOT NULL DEFAULT 'HASH_MISMATCH',
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'RESYNCED')),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    resolved_at TIMESTAMP,
    UNIQUE (table_name, pk_value, status)
);

-- Cấp quyền đọc bảng báo cáo cho BI Analyst nhưng cấm tuyệt đối truy cập vào pii_vault
\connect credit_dw dw_admin
GRANT USAGE ON SCHEMA credit_marts TO bi_analyst_role;
GRANT SELECT ON ALL TABLES IN SCHEMA credit_marts TO bi_analyst_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA credit_marts GRANT SELECT ON TABLES TO bi_analyst_role;

REVOKE ALL ON SCHEMA pii_vault FROM bi_analyst_role;
GRANT USAGE ON SCHEMA pii_vault TO compliance_auditor_role;
GRANT SELECT ON ALL TABLES IN SCHEMA pii_vault TO compliance_auditor_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA pii_vault GRANT SELECT ON TABLES TO compliance_auditor_role;