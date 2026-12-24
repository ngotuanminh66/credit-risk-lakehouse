SELECT
    loan_id::bigint AS loan_id,
    contract_no,
    application_id::bigint AS application_id,
    customer_id::bigint AS customer_id,
    product_id::smallint AS product_id,
    branch_id::smallint AS branch_id,
    disbursement_account_id::bigint AS disbursement_account_id,
    repayment_account_id::bigint AS repayment_account_id,
    disbursed_amount::numeric(18, 2) AS disbursed_amount,
    outstanding_principal::numeric(18, 2) AS outstanding_principal,
    accrued_interest::numeric(18, 2) AS accrued_interest,
    annual_interest_rate::numeric(5, 2) AS annual_interest_rate,
    tenure_months::smallint AS tenure_months,
    disbursement_business_date::date AS disbursement_business_date,
    maturity_date::date AS maturity_date,
    days_past_due::int AS days_past_due,
    debt_group::smallint AS debt_group,
    status,
    disbursement_txn_id::bigint AS disbursement_txn_id,
    created_at::timestamp AS created_at,
    updated_at::timestamp AS updated_at
FROM {{ source('staging', 'src_loan_contracts') }}
WHERE COALESCE(is_deleted, FALSE) = FALSE