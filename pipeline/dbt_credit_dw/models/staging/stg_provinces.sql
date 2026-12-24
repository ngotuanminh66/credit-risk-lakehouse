SELECT
    province_code,
    province_name,
    region,
    is_municipality::boolean AS is_municipality,
    updated_at::timestamp AS updated_at
FROM {{ source('staging', 'src_provinces') }}