SELECT
    product_id::smallint AS product_id,
    product_code,
    product_name,
    loan_category,
    repayment_method,
    base_interest_rate::numeric(5, 2) AS base_interest_rate,
    overdue_penalty_rate::numeric(5, 2) AS overdue_penalty_rate,
    min_tenure_months::smallint AS min_tenure_months,
    max_tenure_months::smallint AS max_tenure_months,
    requires_collateral::boolean AS requires_collateral,
    general_provision_rate::numeric(5, 2) AS general_provision_rate,
    is_active::boolean AS is_active,
    updated_at::timestamp AS updated_at
FROM {{ source('staging', 'src_loan_products') }}