SELECT
    repayment_id::bigint AS repayment_id,
    txn_ref_no,
    loan_id::bigint AS loan_id,
    schedule_id::bigint AS schedule_id,
    account_txn_id::bigint AS account_txn_id,
    business_date::date AS business_date,
    txn_type,
    reversal_of_id::bigint AS reversal_of_id,
    principal_amount::numeric(18, 2) AS principal_amount,
    interest_amount::numeric(18, 2) AS interest_amount,
    penalty_amount::numeric(18, 2) AS penalty_amount,
    amount::numeric(18, 2) AS amount,
    payment_channel,
    created_at::timestamp AS created_at
FROM {{ source('staging', 'src_loan_repayments') }}