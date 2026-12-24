SELECT
    state_id::smallint AS state_id,
    current_business_date::date AS current_business_date,
    previous_business_date::date AS previous_business_date,
    system_status,
    cob_sequence_no::bigint AS cob_sequence_no,
    updated_at::timestamp AS updated_at
FROM {{ source('staging', 'src_system_state') }}
WHERE COALESCE(is_deleted, FALSE) = FALSE