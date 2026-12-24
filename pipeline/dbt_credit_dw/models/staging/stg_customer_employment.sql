SELECT
    employment_id::bigint AS employment_id,
    customer_id::bigint AS customer_id,
    company_name AS company_name_hash,
    industry_sector,
    position_title,
    employment_type,
    monthly_income::numeric(18, 2) AS monthly_income,
    years_of_experience::smallint AS years_of_experience,
    is_current::boolean AS is_current,
    created_at::timestamp AS created_at,
    updated_at::timestamp AS updated_at
FROM {{ source('staging', 'src_customer_employment') }}
WHERE COALESCE(is_deleted, FALSE) = FALSE