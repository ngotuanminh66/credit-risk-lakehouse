-- ==============================================================================
-- KHỞI TẠO 2 DATABASES (oltp, dw) & CÁC SCHEMAS TRONG CÙNG 1 POSTGRES INSTANCE
-- Đặt tại: infrastructure/sql/00_init_databases_and_schemas.sql
-- ==============================================================================

-- 1. Tạo Database DW (nếu POSTGRES_DB mặc định là oltp)
CREATE DATABASE dw;

-- 2. Chuyển sang Database DW để tạo các schema chuyên biệt:
\connect dw;

-- Schema riêng chứa 40+ bảng hệ thống của Airflow (không bị lẫn với bảng DW)
CREATE SCHEMA IF NOT EXISTS airflow_meta AUTHORIZATION de_admin;

-- Các schema phục vụ Data Warehouse & dbt
CREATE SCHEMA IF NOT EXISTS etl_control AUTHORIZATION de_admin;
CREATE SCHEMA IF NOT EXISTS staging AUTHORIZATION de_admin;
CREATE SCHEMA IF NOT EXISTS credit_marts AUTHORIZATION de_admin;
CREATE SCHEMA IF NOT EXISTS pii_vault AUTHORIZATION de_admin;

-- Cấp quyền mặc định
GRANT ALL PRIVILEGES ON SCHEMA airflow_meta, etl_control, staging, credit_marts, pii_vault TO de_admin;
