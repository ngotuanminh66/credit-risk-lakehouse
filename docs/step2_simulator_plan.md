# Kế hoạch Bước 2 (v3 - Bản Chốt Duyệt) – Core Banking OLTP Traffic Simulator

Nguồn tham chiếu:
- [structure.txt](file:///wsl.localhost/Ubuntu/home/admin1/DE/credit-risk-lakehouse/prepare/structure.txt)
- [rules-credit.txt](file:///wsl.localhost/Ubuntu/home/admin1/DE/credit-risk-lakehouse/prepare/rules-credit.txt)
- [01_init_oltp_17_tables.sql](file:///wsl.localhost/Ubuntu/home/admin1/DE/credit-risk-lakehouse/infrastructure/sql/01_init_oltp_17_tables.sql)

Phạm vi triển khai lần này: **Phase 2.0 → 2.6** (hoàn thiện toàn bộ Simulator & kiểm chứng dữ liệu 17 bảng). Phase 2.7 (Kafka/Debezium) thực hiện ở lượt kế tiếp.

---

## 1. Tổng hợp 9 Quyết định Thiết kế đã Chốt

| # | Hạng mục | Quyết định đã chốt |
|:-:|---|---|
| **1** | **Cập nhật DDL** | Sửa trực tiếp trong `infrastructure/sql/01_init_oltp_17_tables.sql`, chạy `docker compose down -v && docker compose up -d postgres` và chạy lại `seed_reference_data.py`. |
| **2** | **Phạm vi thực hiện** | Thực hiện trọn vẹn Phase **2.0 → 2.6** (Simulator + Unit/Golden Tests + 7 Invariants Check). |
| **3** | **Chế độ `backfill` (Khởi tạo lịch sử)** | Mặc định **12 tháng** (365 ngày nghiệp vụ, từ `2025-01-01` đến `2025-12-31`), chạy **hết tốc lực** (không `sleep`) mất khoảng 1–3 phút để có sẵn lịch sử đủ 5 nhóm nợ, thu hồi nợ, tất toán sớm, bút toán đảo. |
| **4** | **Chế độ `run` (Streaming thời gian thực)** | Chạy liên tục với tốc độ **nén thời gian 60×**: **1 phút thực tế = 1 giờ mô phỏng** $\rightarrow$ **24 phút thực tế = 1 ngày nghiệp vụ** $\rightarrow$ **1 ngày chạy thực tế = 60 ngày nghiệp vụ**. |
| **5** | **Quy mô khách hàng** | Khởi tạo **~5.000 khách hàng ban đầu** ở đầu kỳ backfill + trung bình **~15 khách hàng mới/ngày nghiệp vụ** (có thể tùy chỉnh trong config). |
| **6** | **Kiểm soát dung lượng an toàn** | Đặt `TARGET_MB_PER_BUSINESS_DAY = 10` (tương đương ~600MB/ngày chạy thực tế ở tốc độ 60×) kèm ngưỡng an toàn `MAX_TOTAL_DB_GB = 5.0` để tự động tạm dừng tránh đầy ổ cứng. |
| **7** | **Lưu trữ Hồ sơ hành vi ẩn (Sidecar)** | Lưu trong schema riêng **`sim_internal`** nằm trong cùng DB `core_banking` (tách biệt hoàn toàn với 17 bảng `public.*`, không đưa vào CDC). |
| **8** | **Môi trường thực thi** | Chạy trực tiếp trên **WSL Ubuntu** thông qua môi trường ảo Python `.venv` kết nối tới `localhost:5432`. |
| **9** | **Kiểm chứng nghiệp vụ** | Bắt buộc vượt qua **Golden Unit Tests** (khớp từng đồng với ví dụ trong `rules-credit.txt`) và **7 Bất biến (Invariants)** bằng 0 sai lệch sau mỗi kỳ EOD. |

---

## 2. Chi tiết Cập nhật DDL (`01_init_oltp_17_tables.sql`) ở Phase 2.0

1. **Bảng `public.loan_products`:**
   - Thêm cột `repayment_method VARCHAR(20) NOT NULL DEFAULT 'ANNUITY' CHECK (repayment_method IN ('ANNUITY', 'EQUAL_PRINCIPAL'))`.
   - Quy ước sản phẩm: Vay tín chấp (`UNSECURED_CONSUMER`) & Vay mua ô tô (`AUTO_LOAN`) dùng `ANNUITY` (trả góp đều); Vay mua nhà (`MORTGAGE`) & Vay hộ kinh doanh (`BUSINESS_HOUSEHOLD`) dùng `EQUAL_PRINCIPAL` (gốc đều, lãi giảm dần).
2. **Bảng `public.loan_repayments`:**
   - Bỏ `NOT NULL` trên cột `schedule_id` để hỗ trợ `EARLY_SETTLEMENT` (tất toán sớm trả một cục cho toàn bộ hợp đồng, không gắn lẻ vào một kỳ cố định).
   - Thêm ràng buộc: `CHECK (schedule_id IS NOT NULL OR txn_type = 'EARLY_SETTLEMENT')`.
3. **Ràng buộc chống đảo trùng & kiểm tra dấu cho Bút toán đảo (`REVERSAL`):**
   - Tạo Unique Partial Index:
     - `CREATE UNIQUE INDEX uq_account_txn_reversal ON public.account_transactions(reversal_of_txn_id) WHERE reversal_of_txn_id IS NOT NULL;`
     - `CREATE UNIQUE INDEX uq_loan_repayment_reversal ON public.loan_repayments(reversal_of_id) WHERE reversal_of_id IS NOT NULL;`
   - Thêm `CHECK` trên `loan_repayments`:
     - Khi `txn_type = 'REVERSAL'`: `reversal_of_id IS NOT NULL` và `principal_amount <= 0 AND interest_amount <= 0 AND penalty_amount <= 0 AND amount < 0`.
     - Khi `txn_type <> 'REVERSAL'`: `reversal_of_id IS NULL` và `principal_amount >= 0 AND interest_amount >= 0 AND penalty_amount >= 0 AND amount > 0`.
4. **Khởi tạo Schema Sidecar `sim_internal` (cuối file `01_init_oltp_17_tables.sql`):**
   - `sim_internal.customer_behavior`: Lưu `customer_id`, `behavior_profile` (`GOOD`, `OCCASIONAL_LATE`, `STRUGGLING`, `DEFAULTER`), `profile_updated_date`, `default_after_installment`, `payday_of_month`.
   - `sim_internal.behavior_history`: Lưu lịch sử chuyển đổi hồ sơ hành vi theo chuỗi Markov mỗi tháng.
   - `sim_internal.scheduled_events`: Hàng đợi sự kiện hẹn lịch (`due_business_date`, `event_type`, `loan_id`, `schedule_id`, `payload`, `status`) giúp bảo toàn lịch "trả trễ X ngày" hoặc "hứa trả nợ vào ngày Y" ngay cả khi tắt/bật lại Simulator.

---

## 3. Kiến trúc Thư mục & Phân tách Module (`simulator/`)

Giữ đúng cấu trúc trong `prepare/structure.txt` và bổ sung tầng `core/` + `services/` để tách bạch logic nghiệp vụ thuần:

```text
simulator/
├── Dockerfile                          # Image python:3.11-slim nhẹ, tương thích wheel psycopg2
├── requirements.txt                    # psycopg2-binary, pydantic, Faker, PyYAML, pytest
├── main.py                             # CLI Entrypoint: backfill | run | eod-once | check | seed
├── config.py                           # Cấu hình Pydantic (DB, nén 60x, rate limit, tham số rủi ro)
├── core/
│   ├── __init__.py
│   ├── db.py                           # Connection helper, atomic transaction wrapper, pg_advisory_lock
│   ├── clock.py                        # Quản lý system_state.current_business_date & đồng hồ nén 60x
│   ├── token_bucket.py                 # Điều tiết tốc độ MB/ngày nghiệp vụ & giới hạn tổng DB
│   ├── money.py                        # Làm tròn đồng nguyên (round_vnd)
│   └── refno.py                        # Sinh mã giao dịch xác định (Idempotent txn_ref_no)
├── services/
│   ├── __init__.py
│   ├── schedule_service.py             # Công thức ANNUITY & EQUAL_PRINCIPAL (khớp golden test)
│   ├── approval_service.py             # 4 quy tắc xét duyệt khoản vay theo thứ tự
│   ├── allocation_service.py           # Phân bổ tiền trả nợ: kỳ cũ nhất -> Phạt -> Lãi -> Gốc
│   ├── eod_service.py                  # Batch cuối ngày: OVERDUE -> Phạt -> DPD -> Nhóm nợ -> +1 ngày
│   └── invariant_service.py            # 7 câu truy vấn kiểm tra bất biến sổ cái & nhóm nợ
├── generators/
│   ├── __init__.py
│   ├── customer_generator.py           # Sinh customers, addresses, employment, accounts, KYC, behavior
│   ├── loan_generator.py               # Sinh applications -> duyệt -> contracts -> giải ngân -> schedules -> TSĐB
│   ├── transaction_generator.py        # Sinh trả lương, nạp tiền, thu nợ vay, bút toán đảo, tất toán sớm
│   └── risk_generator.py               # Gọi EOD, nâng/hạ nhóm nợ, mở/cập nhật/đóng collection_cases, Markov
├── scripts/
│   └── seed_reference_data.py          # Nạp debt_group_rules, provinces, branches, loan_products, staff
└── tests/
    └── test_generators.py              # Golden tests công thức + Integration test FK + 7 Invariants
```

---

## 4. Chi tiết Nghiệp vụ Theo `rules-credit.txt`

### 4.1. Quy tắc Xét duyệt Khoản vay (theo thứ tự nghiêm ngặt)
1. **Không có nợ xấu:** `customers.worst_debt_group <= 2`.
2. **Điểm tín dụng đạt ngưỡng sản phẩm:**
   - Tín chấp (`UNSECURED_CONSUMER`): `credit_score >= 620`.
   - Thế chấp / Mua xe / Hộ KD: `credit_score >= 550`.
3. **Hệ số DTI (Debt-to-Income):** `(Tổng nghĩa vụ trả nợ hàng tháng hiện tại + PMT khoản vay mới) / monthly_income <= 50%`.
4. **Tài sản đảm bảo (`requires_collateral = TRUE`):** Giá trị định giá `appraised_value * (max_ltv_ratio / 100) >= requested_amount`.

### 4.2. Công thức Lịch trả nợ (Làm tròn về đồng nguyên)
- Lãi suất tháng: $r = \frac{\text{annual\_interest\_rate}}{100 \times 12}$.
- **Trả góp đều (`ANNUITY`):**
  - $\text{PMT} = \text{round}\left(P \times \frac{r}{1 - (1 + r)^{-n}}\right)$.
  - Mỗi kỳ $k < n$: $\text{Lãi}_k = \text{round}(\text{Dư nợ đầu kỳ} \times r)$, $\text{Gốc}_k = \text{PMT} - \text{Lãi}_k$.
  - Kỳ cuối $n$: $\text{Gốc}_n = \text{Dư nợ còn lại}$ (đảm bảo $\sum \text{principal\_due} = \text{disbursed\_amount}$), $\text{Lãi}_n = \text{round}(\text{Gốc}_n \times r)$.
  - *Kiểm chứng chuẩn:* Vay `100.000.000`, lãi `24%/năm`, `12` kỳ $\rightarrow$ `PMT = 9.455.960`; kỳ 1 lãi `2.000.000`, gốc `7.455.960`; kỳ 2 lãi `1.850.881`, gốc `7.605.079`; kỳ cuối tổng `9.455.957`; tổng gốc `100.000.000`, tổng lãi `13.471.517`.
- **Trả gốc đều (`EQUAL_PRINCIPAL`):**
  - Mỗi kỳ $k < n$: $\text{Gốc}_k = \text{round}(P / n)$, kỳ cuối trả phần gốc còn lại. Lãi tính trên dư nợ đầu kỳ.
  - *Kiểm chứng chuẩn:* Vay `300.000.000`, lãi `9,5%/năm`, `60` kỳ $\rightarrow$ gốc `5.000.000`/kỳ, lãi kỳ 1 `2.375.000`, kỳ 2 `2.335.417`.

### 4.3. Hồ sơ Hành vi Khách hàng & Phân bổ Thu nợ
- **Tỷ trọng khởi tạo:** `GOOD` (70%), `OCCASIONAL_LATE` (20%), `STRUGGLING` (8%), `DEFAULTER` (2%) + chuyển dịch Markov nhẹ mỗi đầu tháng để tỷ lệ quá hạn tổng thể xoay quanh ngưỡng ~7%.
- **Luồng trả nợ (1 DB Transaction nguyên tử):**
  1. Khóa dòng tài khoản (`SELECT ... FOR UPDATE`) trước, khóa hợp đồng sau.
  2. Kiểm tra số dư `accounts.balance`. Nếu không đủ $\rightarrow$ trích nợ tự động thất bại, kỳ giữ nguyên chưa trả.
  3. Nếu đủ $\rightarrow$ ghi `account_transactions` (`LOAN_REPAYMENT_DEBIT`, số âm) và trừ `accounts.balance`.
  4. Phân bổ tiền theo thứ tự: **Kỳ cũ nhất trước**; trong mỗi kỳ thu **Phạt (`penalty`) $\rightarrow$ Lãi (`interest`) $\rightarrow$ Gốc (`principal`)**.
  5. Chèn các dòng `loan_repayments`, cập nhật `principal_paid`, `interest_paid`, `penalty_paid`, `status` (`PARTIAL` / `PAID`) trên `loan_schedules`, giảm `outstanding_principal` trên `loan_contracts`. Khi hết sạch các kỳ $\rightarrow$ hợp đồng chuyển sang `CLOSED`.

### 4.4. Bút toán đảo (`REVERSAL`) & Tất toán sớm (`EARLY_SETTLEMENT`)
- **Bút toán đảo:** Chèn dòng `REVERSAL` ngược dấu vào `account_transactions` (hoàn số dư) và `loan_repayments` (thành phần âm, trỏ `reversal_of_id` về dòng gốc); hoàn lại các cột `*_paid` của kỳ, cộng trả lại `outstanding_principal`, khôi phục trạng thái kỳ (`UNPAID`/`PARTIAL`/`OVERDUE`) và hợp đồng.
- **Tất toán sớm:** Thu toàn bộ `outstanding_principal` + lãi kỳ hiện tại tính theo số ngày thực tế đã qua + phạt tồn đọng; ghi 1 dòng `loan_repayments` loại `EARLY_SETTLEMENT` (`schedule_id = NULL`), cập nhật các kỳ tương lai để tổng đã trả khớp bất biến, đóng hợp đồng (`CLOSED`) và giải chấp TSĐB (`RELEASED`).

### 4.5. Khóa sổ Cuối ngày (EOD / COB Độc quyền)
Chạy cuối mỗi ngày nghiệp vụ (giữ `pg_advisory_lock` và đặt `system_state.system_status = 'COB_RUNNING'`):
1. Đánh dấu mọi kỳ có `due_date < current_business_date` chưa trả đủ thành `OVERDUE`.
2. Tính lãi phạt ngày hôm đó cho các kỳ `OVERDUE`:
   $$\text{Phạt cộng thêm} = \text{round}\left((\text{principal\_due} - \text{principal\_paid}) \times \frac{\text{annual\_penalty\_rate}}{365}\right)$$
   *(Khớp ví dụ: gốc quá hạn `7.455.960`, phạt `36%/năm`, sau 15 ngày lũy kế `110.307` — làm tròn mỗi ngày hoặc lũy kế theo số ngày quá hạn).*
3. Tính `days_past_due = current_business_date - min(due_date của kỳ chưa trả đủ)`.
4. Cập nhật `loan_contracts.days_past_due`, tra bảng `debt_group_rules` cập nhật `debt_group` (1–5) và `status` (`ACTIVE`/`OVERDUE`).
5. Cập nhật `customers.worst_debt_group` = nhóm nợ cao nhất trong các hợp đồng đang mở của khách (về 1 nếu không còn hợp đồng mở).
6. Mở/nâng bậc/đóng `collection_cases` theo DPD (`1–10`: `EARLY_REMINDER_SMS`, `11–30`: `CALL_COLLECTION`, `31–90`: `FIELD_VISIT`, `>90`: `LEGAL_LITIGATION`; khi `DPD = 0` chuyển `CURED`).
7. Chạy **7 Bất biến Tự kiểm (Invariants)**.
8. Tăng `current_business_date` lên 1 ngày, tăng `cob_sequence_no`, mở lại `system_status = 'OPEN'`.

---

## 5. Lộ trình Thực thi Từng Bước (Phase 2.0 → 2.6)

| Phase | Công việc thực hiện | Đầu ra kiểm chứng |
|:---:|---|---|
| **Phase 2.0** | Sửa `01_init_oltp_17_tables.sql` (thêm `repayment_method`, sửa `schedule_id`, thêm index/check `REVERSAL`, tạo schema `sim_internal`). Chạy `docker compose down -v && docker compose up -d postgres`. | Container `credit-postgres` khởi tạo sạch, có đủ 17 bảng `public` + 3 bảng `sim_internal`. |
| **Phase 2.1** | Cập nhật `seed_reference_data.py` (thêm `repayment_method` cho 6 sản phẩm) và chạy nạp mồi. | 5 nhóm nợ, 20 tỉnh, 15 chi nhánh, 6 sản phẩm, 60 nhân sự sẵn sàng. |
| **Phase 2.2** | Viết `core/` (`db.py`, `clock.py`, `money.py`, `refno.py`, `token_bucket.py`) và `services/` (`schedule_service.py`, `approval_service.py`, `allocation_service.py`). Chạy Golden Unit Tests. | `pytest` pass 100% các con số ví dụ trong `rules-credit.txt`. |
| **Phase 2.3** | Viết `customer_generator.py` & `loan_generator.py` (sinh khách, hồ sơ hành vi, xét duyệt, giải ngân, lịch trả nợ, TSĐB). | Tạo thử khách & khoản vay thành công, khớp khóa ngoại. |
| **Phase 2.4** | Viết `transaction_generator.py` (trả lương, thu nợ tự động, phân bổ nhiều kỳ, bút toán đảo, tất toán sớm). | Sổ cái CASA & sổ cái thu nợ vay cân đối tuyệt đối. |
| **Phase 2.5** | Viết `eod_service.py`, `risk_generator.py` và `invariant_service.py` (7 bất biến). | Chạy EOD nâng/hạ DPD, nhóm nợ 1–5, mở/đóng hồ sơ thu hồi nợ; 7/7 bất biến = 0 lỗi. |
| **Phase 2.6** | Viết `main.py` (`backfill` 12 tháng + `run` nén 60×), hoàn thiện `test_generators.py`, chạy thực tế `backfill --months 12` để nạp dữ liệu vào DB. | DB có đầy đủ dữ liệu 12 tháng (~10.000+ khách hàng, đủ nhóm nợ 1–5), 7/7 bất biến PASS 100%. |
