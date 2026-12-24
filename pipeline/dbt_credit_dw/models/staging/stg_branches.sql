SELECT
    branch_id::smallint AS branch_id,
    branch_code,
    branch_name,
    province_code,
    address,
    is_active::boolean AS is_active,
    created_at::timestamp AS created_at,
    updated_at::timestamp AS updated_at
FROM {{ source('staging', 'src_branches') }}