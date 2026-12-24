---


```markdown
# Credit Risk Data Lakehouse (End-to-End Banking ELT Platform)

Nền tảng **Data Lakehouse cho Quản trị Rủi ro Tín dụng Ngân hàng** xây dựng hoàn chỉnh từ nguồn Core Banking OLTP (17 bảng nghiệp vụ chuẩn phân loại nợ Thông tư 11/2021/TT-NHNN) đến Data Warehouse Star Schema, bảo mật PII tự động theo Metadata, đối soát mã băm hằng đêm kèm Self-Healing và điều phối tự động bằng Apache Airflow.

---

## 1. Kiến trúc Hệ thống (Architecture)

```mermaid
flowchart LR
    subgraph OLTP["Core Banking OLTP (PostgreSQL 16)"]
        SIM["Traffic Simulator<br/>(17 bảng, 7 Invariants)"] --> PG_OLTP[("core_banking<br/>v_pii_catalog")]
    end

    subgraph INGEST["Ingestion Layer (HDFS / Delta Lake Raw)"]
        PG_OLTP -- "WAL (11 bảng CDC)" --> DBZ["Debezium Connect"] --> KFK["Apache Kafka<br/>(KRaft Mode)"]
        KFK -- "Spark Structured Streaming<br/>availableNow=True (15m)" --> RAW_CDC[("/datalake/raw/cdc")]
        PG_OLTP -- "Spark JDBC<br/>(3 Inc + 4 Full)" --> RAW_BATCH[("/datalake/raw/{inc,full}")]
    end

    subgraph PROCESS["Processing & PII Governance (PySpark)"]
        RAW_CDC --> PROC["transform_raw_to_processed.py<br/>Dedup LSN/WM • SHA-256 Salt"]
        RAW_BATCH --> PROC
        PG_OLTP -. "Metadata PII:high" .-> PROC
        PROC --> HDFS_PROC[("/datalake/processed")]
        PROC --> HDFS_VAULT[("/datalake/pii_vault")]
    end

    subgraph DW["Data Warehouse (credit_dw - PostgreSQL 16)"]
        HDFS_PROC --> LOAD["reconcile_and_load_staging.py<br/>Đối soát 1-N CASA ↔ Vay"]
        HDFS_VAULT --> LOAD
        LOAD --> STG[("staging.src_*")]
        LOAD --> VAULT[("pii_vault.vault_*<br/>compliance_auditor_role")]
        STG --> DBT["dbt Core<br/>Snapshots SCD2 • Star Schema • Tests"]
        DBT --> MARTS[("credit_marts<br/>dim_* & fact_*<br/>bi_analyst_role")]
    end

    subgraph OPS["Control-Plane, Safety Net & Orchestration"]
        AF["Apache Airflow 2.9<br/>(3 DAGs • LocalExecutor)"]
        RECON["Nightly Hash Reconcile<br/>& Self-Healing Resync"]
        COMP["HDFS Raw Compaction"]
        PG_OLTP -. "7-day Row Hash" .-> RECON
        STG -. "Compare & Heal" .-> RECON
    end