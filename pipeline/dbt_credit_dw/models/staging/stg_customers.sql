-- lọc is_deleted = FALSE để dbt snapshot với invalidate_hard_deletes=true tự động đóng phiên bản SCD2 khi có GDPR delete
SELECT
    customer_id::bigint AS customer_id,
    cif_number,
    managing_branch_id::smallint AS managing_branch_id,
    full_name AS full_name_hash,
    date_of_birth AS date_of_birth_hash,
    gender,
    national_id AS national_id_hash,
    phone_number AS phone_number_hash,
    email AS email_hash,
    customer_segment,
    credit_score::smallint AS credit_score,
    worst_debt_group::smallint AS worst_debt_group,
    kyc_status,
    onboarding_business_date::date AS onboarding_business_date,
    created_at::timestamp AS created_at,
    updated_at::timestamp AS updated_at
FROM {{ source('staging', 'src_customers') }}
WHERE COALESCE(is_deleted, FALSE) = FALSE