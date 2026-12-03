{{config(materialized='table')}}

SELECT 
    c.loan_id,
    c.contract_no,
    c.customer_id,
    c.product_id,
    c.branch_id,
    c.outstanding_principal,
    c.accrued_interest,
    c.days_past_due,
    c.debt_group,
    CASE WHEN c.debt_group >= 3 THEN TRUE ELSE FALSE END AS is_npl,
    CURRENT_DATE as snapshot_date
FROM {{source('staging','stg_loan_contracts')}} c
