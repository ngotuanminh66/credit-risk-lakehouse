SELECT
    collateral_id::bigint AS collateral_id,
    collateral_code,
    loan_id::bigint AS loan_id,
    owner_customer_id::bigint AS owner_customer_id,
    collateral_type,
    province_code,
    appraised_value::numeric(18, 2) AS appraised_value,
    max_ltv_ratio::numeric(5, 2) AS max_ltv_ratio,
    nhnn_deduction_rate::numeric(5, 2) AS nhnn_deduction_rate,
    last_valuation_business_date::date AS last_valuation_business_date,
    status,
    created_at::timestamp AS created_at,
    updated_at::timestamp AS updated_at
FROM {{ source('staging', 'src_collaterals') }}
WHERE COALESCE(is_deleted, FALSE) = FALSE