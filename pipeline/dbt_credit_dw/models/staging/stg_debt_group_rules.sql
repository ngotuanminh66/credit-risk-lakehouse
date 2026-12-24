SELECT
    group_code::smallint AS group_code,
    group_name,
    min_dpd::int AS min_dpd,
    max_dpd::int AS max_dpd,
    specific_provision_rate::numeric(5, 2) AS specific_provision_rate,
    is_npl::boolean AS is_npl,
    updated_at::timestamp AS updated_at
FROM {{ source('staging', 'src_debt_group_rules') }}