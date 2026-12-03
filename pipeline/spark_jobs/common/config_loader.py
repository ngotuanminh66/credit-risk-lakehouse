# FILE: pipeline/spark_jobs/common/config_loader.py
import os
import yaml

def load_tables_config(config_path: str = "/opt/configs/tables.yml") -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

def get_oltp_jdbc_config() -> dict:
    return {
        "url": os.getenv("OLTP_JDBC_URL", "jdbc:postgresql://postgres-oltp:5432/core_banking"),
        "properties": {
            "user": os.getenv("OLTP_DB_USER", "bank_admin"),
            "password": os.getenv("OLTP_DB_PASSWORD", "bank_password"),
            "driver": "org.postgresql.Driver",
        },
    }

def get_dw_jdbc_config() -> dict:
    return {
        "url": os.getenv("DW_JDBC_URL", "jdbc:postgresql://postgres-dw:5432/credit_dw"),
        "properties": {
            "user": os.getenv("DW_DB_USER", "dw_admin"),
            "password": os.getenv("DW_DB_PASSWORD", "dw_password"),
            "driver": "org.postgresql.Driver",
        },
    }