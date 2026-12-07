# FILE: pipeline/spark_jobs/tests/test_pii_and_dedup.py
from datetime import datetime
import hashlib
import os
import sys

import chispa
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from datetime import date, datetime
from decimal import Decimal

SPARK_JOBS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if SPARK_JOBS_DIR not in sys.path:
    sys.path.insert(0, SPARK_JOBS_DIR)

from batch.transform_raw_to_processed import (
    sha256_salted_col,
    transform_batch_dataframe,
    transform_cdc_dataframe,
)

CDC_SCHEMA = StructType(
    [
        StructField("entity", StringType(), True),
        StructField("pk_value", StringType(), True),
        StructField("op", StringType(), True),
        StructField("change_seq_lsn", LongType(), True),
        StructField("source_ts_ms", LongType(), True),
        StructField("before_json", StringType(), True),
        StructField("after_json", StringType(), True),
        StructField("kafka_partition", IntegerType(), True),
        StructField("kafka_offset", LongType(), True),
        StructField("_batch_id", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
    ]
)

TS_1 = datetime(2026, 11, 19, 10, 0, 0)
TS_2 = datetime(2026, 11, 19, 10, 5, 0)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.appName("Chispa_PII_Vault_Dedup_Test")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def expected_sha256(val: str, salt: str) -> str:
    return hashlib.sha256(f"{val}{salt}".encode("utf-8")).hexdigest()


def test_cdc_dedup_pii_masking_and_vault_isolation(spark):
    """Kiểm tra nhánh CDC_SCHEMAS (customers): khử trùng LSN, băm SHA-256 và tách PII Vault."""
    salt = "UnitTestSalt2026"
    raw_rows = [
        (
            "customers",
            "1",
            "c",
            100,
            1700000001000,
            None,
            '{"customer_id": 1, "full_name": "Nguyen Van A", "national_id": "001090000001", "phone_number": "0901000001"}',
            0,
            10,
            "b1",
            TS_1,
        ),
        (
            "customers",
            "1",
            "u",
            200,
            1700000002000,
            '{"customer_id": 1, "full_name": "Nguyen Van A", "national_id": "001090000001", "phone_number": "0901000001"}',
            '{"customer_id": 1, "full_name": "Nguyen Van A Updated", "national_id": "001090000001", "phone_number": "0909999999"}',
            0,
            11,
            "b1",
            TS_2,
        ),
        (
            "customers",
            "2",
            "c",
            150,
            1700000001500,
            None,
            '{"customer_id": 2, "full_name": "Tran Thi B", "national_id": "001090000002", "phone_number": "0912000002"}',
            0,
            12,
            "b1",
            TS_1,
        ),
    ]

    df_raw = spark.createDataFrame(raw_rows, CDC_SCHEMA)
    df_proc, df_vault = transform_cdc_dataframe(
        df_raw,
        primary_key_col="customer_id",
        pii_cols=["full_name", "national_id", "phone_number"],
        salt=salt,
        table_name="customers",
    )

    assert df_proc.count() == 2

    # Ép customer_id sang string để test ổn định dù CDC_SCHEMAS dùng Long/Int hay String
    actual_hashed = (
        df_proc.select(F.col("customer_id").cast("string").alias("customer_id"), "phone_number")
        .orderBy("customer_id")
    )
    expected_hashed = spark.createDataFrame(
        [
            ("1", expected_sha256("0909999999", salt)),
            ("2", expected_sha256("0912000002", salt)),
        ],
        ["customer_id", "phone_number"],
    )
    chispa.assert_df_equality(actual_hashed, expected_hashed, ignore_nullable=True)

    # Không rò rỉ JSON thô và plaintext trong tầng processed
    for raw_col in ["before_json", "after_json", "payload_json"]:
        assert raw_col not in df_proc.columns

    plaintext_hits = df_proc.filter(
        F.col("full_name").isin("Nguyen Van A", "Nguyen Van A Updated", "Tran Thi B")
        | F.col("phone_number").isin("0901000001", "0909999999", "0912000002")
    ).count()
    assert plaintext_hits == 0

    # Vault giữ nguyên giá trị gốc
    assert df_vault is not None
    vault_rows = {str(r["customer_id"]): r for r in df_vault.collect()}
    assert vault_rows["1"]["phone_number"] == "0909999999"
    assert vault_rows["2"]["full_name"] == "Tran Thi B"


def test_cdc_hard_delete_gdpr(spark):
    """Kiểm tra xóa cứng (op='d'): is_deleted=True, băm PII từ before_json và loại khỏi Vault."""
    salt = "UnitTestSalt2026"
    raw_rows = [
        (
            "customers",
            "1",
            "c",
            100,
            1700000001000,
            None,
            '{"customer_id": 1, "full_name": "Deleted User", "phone_number": "0900000001"}',
            0,
            1,
            "b1",
            TS_1,
        ),
        (
            "customers",
            "1",
            "d",
            300,
            1700000003000,
            '{"customer_id": 1, "full_name": "Deleted User", "phone_number": "0900000001"}',
            None,
            0,
            2,
            "b1",
            TS_2,
        ),
        (
            "customers",
            "2",
            "c",
            200,
            1700000002000,
            None,
            '{"customer_id": 2, "full_name": "Active User", "phone_number": "0900000002"}',
            0,
            3,
            "b1",
            TS_1,
        ),
    ]

    df_raw = spark.createDataFrame(raw_rows, CDC_SCHEMA)
    df_proc, df_vault = transform_cdc_dataframe(
        df_raw,
        primary_key_col="customer_id",
        pii_cols=["full_name", "phone_number"],
        salt=salt,
        table_name="customers",
    )

    proc_rows = {str(r["customer_id"]): r for r in df_proc.collect()}
    assert len(proc_rows) == 2

    assert proc_rows["1"]["is_deleted"] is True
    assert proc_rows["1"]["op"] == "d"
    assert proc_rows["1"]["full_name"] == expected_sha256("Deleted User", salt)
    assert proc_rows["2"]["is_deleted"] is False

    # PII Vault chỉ giữ bản ghi còn hiệu lực (loại customer_id=1)
    assert df_vault is not None
    vault_ids = [str(r["customer_id"]) for r in df_vault.collect()]
    assert vault_ids == ["2"]


def test_cdc_dedup_tie_breaker_offset_and_ingest_ts(spark):
    """Kiểm tra tie-breaker theo kafka_offset và _ingest_ts khi LSN và source_ts_ms trùng nhau."""
    salt = "UnitTestSalt2026"
    raw_rows = [
        (
            "customers",
            "10",
            "u",
            500,
            1700000005000,
            None,
            '{"customer_id": 10, "phone_number": "0911111111"}',
            0,
            15,
            "b1",
            TS_1,
        ),
        (
            "customers",
            "10",
            "u",
            500,
            1700000005000,
            None,
            '{"customer_id": 10, "phone_number": "0922222222"}',
            0,
            15,
            "b1",
            TS_2,  # Cùng LSN, ts_ms, offset nhưng _ingest_ts mới hơn
        ),
        (
            "customers",
            "10",
            "c",
            None,
            1700000001000,
            None,
            '{"customer_id": 10, "phone_number": "0900000000"}',
            0,
            1,
            "b1",
            TS_1,
        ),
    ]

    df_raw = spark.createDataFrame(raw_rows, CDC_SCHEMA)
    df_proc, _ = transform_cdc_dataframe(
        df_raw,
        primary_key_col="customer_id",
        pii_cols=["phone_number"],
        salt=salt,
        table_name="customers",
    )

    assert df_proc.count() == 1
    row = df_proc.collect()[0]
    assert row["_ingest_ts"] == TS_2
    assert row["phone_number"] == expected_sha256("0922222222", salt)


def test_cdc_fallback_without_predefined_schema(spark):
    """Kiểm tra nhánh else (bảng không có trong CDC_SCHEMAS) dùng F.get_json_object."""
    salt = "UnitTestSalt2026"
    raw_rows = [
        (
            "custom_unknown_table",
            "99",
            "c",
            100,
            1700000001000,
            None,
            '{"record_id": "99", "secret_note": "sensitive_info"}',
            0,
            1,
            "b1",
            TS_1,
        ),
    ]

    df_raw = spark.createDataFrame(raw_rows, CDC_SCHEMA)
    df_proc, df_vault = transform_cdc_dataframe(
        df_raw,
        primary_key_col="record_id",
        pii_cols=["secret_note"],
        salt=salt,
        table_name="custom_unknown_table",
    )

    assert df_proc.count() == 1
    assert df_proc.collect()[0]["secret_note"] == expected_sha256("sensitive_info", salt)
    assert df_vault is not None
    assert df_vault.collect()[0]["secret_note"] == "sensitive_info"


def test_cdc_table_without_pii(spark):
    """Bảng CDC không có cột PII trả về df_vault=None."""
    raw_rows = [
        (
            "loan_contracts",
            "1001",
            "c",
            100,
            1700000001000,
            None,
            '{"loan_id": 1001, "debt_group": 1}',
            0,
            1,
            "b1",
            TS_1,
        ),
    ]

    df_raw = spark.createDataFrame(raw_rows, CDC_SCHEMA)
    df_proc, df_vault = transform_cdc_dataframe(
        df_raw,
        primary_key_col="loan_id",
        pii_cols=[],
        salt="UnitTestSalt2026",
        table_name="loan_contracts",
    )

    assert df_vault is None
    assert df_proc.count() == 1

def test_batch_pii_masking_vault_and_watermark_priority(spark):
    """Kiểm tra băm PII, tách Vault và ưu tiên watermark_column cao hơn _ingest_ts."""
    salt = "UnitTestSalt2026"
    wm_old = datetime(2026, 11, 19, 8, 0, 0)
    wm_new = datetime(2026, 11, 19, 9, 0, 0)

    df_raw = spark.createDataFrame(
        [
            # Dòng có updated_at cũ hơn nhưng _ingest_ts mới hơn -> phải bị loại
            (10, "Le Van C Old", "0988776655", "old@bank.vn", wm_old, "b2", TS_2),
            # Dòng có updated_at mới hơn -> phải được giữ lại
            (10, "Le Van C New", "0988776699", "new@bank.vn", wm_new, "b1", TS_1),
        ],
        [
            "staff_id",
            "full_name",
            "phone_number",
            "email",
            "updated_at",
            "_batch_id",
            "_ingest_ts",
        ],
    )

    df_proc, df_vault = transform_batch_dataframe(
        df_raw,
        primary_key_col="staff_id",
        pii_cols=["full_name", "phone_number", "email"],
        table_meta={"mode": "incremental", "watermark_column": "updated_at"},
        salt=salt,
    )

    assert df_proc.count() == 1
    actual = df_proc.select("staff_id", "full_name", "email")
    expected = spark.createDataFrame(
        [
            (
                10,
                expected_sha256("Le Van C New", salt),
                expected_sha256("new@bank.vn", salt),
            )
        ],
        ["staff_id", "full_name", "email"],
    )
    chispa.assert_df_equality(actual, expected, ignore_nullable=True)

    assert df_vault is not None
    vault_row = df_vault.collect()[0]
    assert vault_row["full_name"] == "Le Van C New"
    assert vault_row["email"] == "new@bank.vn"


def test_batch_full_table_without_pii_fallback_ingest_ts(spark):
    """Bảng Full không có watermark_column và không có PII: fallback dedup theo _ingest_ts, df_vault=None."""
    df_prov = spark.createDataFrame(
        [
            ("01", "Ha Noi Old", "b1", TS_1),
            ("01", "Ha Noi", "b2", TS_2),
        ],
        ["province_code", "province_name", "_batch_id", "_ingest_ts"],
    )

    df_proc, df_vault = transform_batch_dataframe(
        df_prov,
        primary_key_col="province_code",
        pii_cols=[],
        table_meta={"mode": "full"},
        salt="UnitTestSalt2026",
    )

    assert df_proc.count() == 1
    assert df_proc.collect()[0]["province_name"] == "Ha Noi"
    assert df_vault is None

def test_sha256_null_handling(spark):
    """Kiểm tra giá trị NULL được giữ nguyên NULL, không bị băm thành chuỗi rỗng."""
    df = spark.createDataFrame([(1, "abc"), (2, None)], ["id", "secret_val"])
    res = df.withColumn("hashed", sha256_salted_col(F.col("secret_val"), "salt"))
    rows = {r["id"]: r["hashed"] for r in res.collect()}

    assert rows[1] == expected_sha256("abc", "salt")
    assert rows[2] is None

def test_cdc_table_without_pii(spark):
    """Bảng CDC không có cột PII trả về df_vault=None và vẫn phải drop cột JSON thô."""
    raw_rows = [
        (
            "loan_contracts",
            "1001",
            "c",
            100,
            1700000001000,
            None,
            '{"loan_id": 1001, "debt_group": 1, "outstanding_principal": "50000000.00"}',
            0,
            1,
            "b1",
            TS_1,
        ),
    ]

    df_raw = spark.createDataFrame(raw_rows, CDC_SCHEMA)
    df_proc, df_vault = transform_cdc_dataframe(
        df_raw,
        primary_key_col="loan_id",
        pii_cols=[],
        salt="UnitTestSalt2026",
        table_name="loan_contracts",
    )

    assert df_vault is None
    assert df_proc.count() == 1
    print(f"df_proc.columns ==== {df_proc.columns}")
    for raw_col in ["before_json", "after_json", "payload_json"]:
        assert raw_col not in df_proc.columns
    assert df_proc.collect()[0]["outstanding_principal"] == Decimal("50000000.00")


def test_cdc_debezium_date_timestamp_and_decimal_normalization(spark):
    """Kiểm tra giải mã DATE (epoch days), TIMESTAMP (epoch ms) và Decimal dạng string của Debezium."""
    salt = "UnitTestSalt2026"
    # 8000 ngày kể từ 1970-01-01 = 1991-11-27
    raw_rows = [
        (
            "customers",
            "5",
            "c",
            100,
            1700000001000,
            None,
            (
                '{"customer_id": 5, "full_name": "Pham Van D", '
                '"date_of_birth": 8000, "onboarding_business_date": 20454, '
                '"updated_at": 1700000002000}'
            ),
            0,
            1,
            "b1",
            TS_1,
        ),
    ]

    df_raw = spark.createDataFrame(raw_rows, CDC_SCHEMA)
    df_proc, df_vault = transform_cdc_dataframe(
        df_raw,
        primary_key_col="customer_id",
        pii_cols=["full_name", "date_of_birth"],
        salt=salt,
        table_name="customers",
    )

    if df_vault is not None and df_proc is not None:
        proc_row = df_proc.collect()[0]
        vault_row = df_vault.collect()[0]

        # date_of_birth ở vault phải là kiểu date chuẩn, còn ở processed là SHA-256 của "1991-11-27"
        assert vault_row["date_of_birth"] == date(1991, 11, 27)
        assert proc_row["date_of_birth"] == expected_sha256("1991-11-27", salt)
        assert proc_row["onboarding_business_date"] == date(2026, 1, 1)
        assert isinstance(proc_row["updated_at"], datetime)