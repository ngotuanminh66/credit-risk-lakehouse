{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['product_id'], 'unique': True},
            {'columns': ['loan_category']}
        ]
    )
}}

SELECT
    product_id,
    product_code,
    product_name,
    loan_category,
    repayment_method,
    base_interest_rate,
    overdue_penalty_rate,
    min_tenure_months,
    max_tenure_months,
    requires_collateral,
    general_provision_rate,
    is_active,
    updated_at
FROM {{ ref('stg_loan_products') }}