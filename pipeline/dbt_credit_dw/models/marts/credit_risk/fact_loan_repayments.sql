-- (Incremental + Point-in-Time Join lấy đúng customer_sk, credit_score và debt_group tại thời điểm trả nợ, 
-- kèm fallback an toàn cho dữ liệu lịch sử backfill)

{{
    config(
        materialized='incremental',
        unique_key='repayment_id',
        incremental_strategy='delete+insert',
        indexes=[
            {'columns': ['repayment_id'], 'unique': True},
            {'columns': ['business_date', 'branch_id']},
            {'columns': ['loan_id']},
            {'columns': ['customer_sk']}
        ]
    )
}}

WITH base_repayments AS (
    SELECT
        r.repayment_id,
        r.txn_ref_no,
        r.loan_id,
        r.schedule_id,
        r.account_txn_id,
        r.business_date,
        r.txn_type,
        r.reversal_of_id,
        r.principal_amount,
        r.interest_amount,
        r.penalty_amount,
        r.amount,
        r.payment_channel,
        r.created_at,
        lc.customer_id,
        lc.product_id,
        lc.branch_id
    FROM {{ ref('stg_loan_repayments') }} r
    JOIN {{ ref('stg_loan_contracts') }} lc
        ON r.loan_id = lc.loan_id
    {% if is_incremental() %}
    WHERE r.created_at >= (
        SELECT COALESCE(MAX(created_at), '1970-01-01'::timestamp) - INTERVAL '2 hours'
        FROM {{ this }}
    )
    {% endif %}
),
first_customer_ver AS (
    SELECT DISTINCT ON (customer_id)
        customer_id,
        customer_sk,
        credit_score,
        worst_debt_group
    FROM {{ ref('dim_customers_scd2') }}
    ORDER BY customer_id, dbt_valid_from ASC
),
first_loan_ver AS (
    SELECT DISTINCT ON (loan_id)
        loan_id,
        debt_group,
        days_past_due
    FROM {{ ref('snp_loan_contracts') }}
    ORDER BY loan_id, dbt_valid_from ASC
)
SELECT
    br.repayment_id,
    br.txn_ref_no,
    br.loan_id,
    br.schedule_id,
    br.account_txn_id,
    br.customer_id,
    COALESCE(dc_pit.customer_sk, dc_first.customer_sk) AS customer_sk,
    br.product_id,
    br.branch_id,
    br.business_date,
    br.txn_type,
    br.reversal_of_id,
    br.payment_channel,
    br.principal_amount,
    br.interest_amount,
    br.penalty_amount,
    br.amount,
    COALESCE(lc_pit.debt_group, lc_first.debt_group) AS debt_group_at_repayment,
    COALESCE(lc_pit.days_past_due, lc_first.days_past_due) AS dpd_at_repayment,
    COALESCE(dc_pit.credit_score, dc_first.credit_score) AS customer_credit_score_at_repayment,
    COALESCE(dc_pit.worst_debt_group, dc_first.worst_debt_group) AS customer_worst_debt_group_at_repayment,
    (br.txn_type = 'REVERSAL') AS is_reversal,
    br.created_at
FROM base_repayments br
LEFT JOIN {{ ref('dim_customers_scd2') }} dc_pit
    ON br.customer_id = dc_pit.customer_id
   AND br.created_at >= dc_pit.dbt_valid_from
   AND (br.created_at < dc_pit.dbt_valid_to OR dc_pit.dbt_valid_to IS NULL)
LEFT JOIN first_customer_ver dc_first
    ON br.customer_id = dc_first.customer_id
LEFT JOIN {{ ref('snp_loan_contracts') }} lc_pit
    ON br.loan_id = lc_pit.loan_id
   AND br.created_at >= lc_pit.dbt_valid_from
   AND (br.created_at < lc_pit.dbt_valid_to OR lc_pit.dbt_valid_to IS NULL)
LEFT JOIN first_loan_ver lc_first
    ON br.loan_id = lc_first.loan_id