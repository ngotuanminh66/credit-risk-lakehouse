SELECT
    address_id::bigint AS address_id,
    customer_id::bigint AS customer_id,
    address_type,
    street_address AS street_address_hash,
    ward_commune,
    district,
    province_code,
    is_primary::boolean AS is_primary,
    created_at::timestamp AS created_at,
    updated_at::timestamp AS updated_at
FROM {{ source('staging', 'src_customer_addresses') }}
WHERE COALESCE(is_deleted, FALSE) = FALSE