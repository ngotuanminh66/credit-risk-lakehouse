{% snapshot snp_loan_contracts %}

{{
    config(
        target_schema='staging',
        unique_key='loan_id',
        strategy='check',
        check_cols=['days_past_due', 'debt_group', 'status', 'annual_interest_rate'],
        invalidate_hard_deletes=true
    )
}}

SELECT
    loan_id,
    contract_no,
    customer_id,
    product_id,
    branch_id,
    disbursed_amount,
    outstanding_principal,
    accrued_interest,
    annual_interest_rate,
    tenure_months,
    disbursement_business_date,
    maturity_date,
    days_past_due,
    debt_group,
    status,
    updated_at
FROM {{ ref('stg_loan_contracts') }}

{% endsnapshot %}