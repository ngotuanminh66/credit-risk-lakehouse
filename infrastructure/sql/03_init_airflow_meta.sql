-- ============================================================================
-- MÔ TẢ: Khởi tạo độc lập User airflow_user và Database airflow_meta.
-- ============================================================================
SET client_encoding = 'UTF8';

-- 1. Tạo User chuyên biệt cho Airflow
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'airflow_user') THEN
        CREATE USER airflow_user WITH PASSWORD 'airflow_password';
    END IF;
END
$$;

-- 2. Tạo Database airflow_meta tách biệt hoàn toàn với core_banking và credit_dw
SELECT 'CREATE DATABASE airflow_meta OWNER airflow_user'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow_meta')\gexec

GRANT ALL PRIVILEGES ON DATABASE airflow_meta TO airflow_user;

-- 3. Tối ưu hóa I/O riêng cho Database airflow_meta
ALTER DATABASE airflow_meta SET synchronous_commit = off;
ALTER DATABASE airflow_meta SET timezone TO 'Asia/Ho_Chi_Minh';

-- 4. Cấp quyền trên schema public
\connect airflow_meta postgres

GRANT ALL ON SCHEMA public TO airflow_user;
ALTER SCHEMA public OWNER TO airflow_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO airflow_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO airflow_user;