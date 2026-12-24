{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['customer_sk'], 'unique': True},
            {'columns': ['customer_id', 'dbt_valid_from', 'dbt_valid_to']},
            {'columns': ['is_current']}
        ]
    )
}}

WITH primary_address AS (
    SELECT DISTINCT ON (customer_id)
        customer_id,
        ward_commune,
        district,
        province_code
    FROM {{ ref('stg_customer_addresses') }}
    ORDER BY customer_id, is_primary DESC, updated_at DESC, address_id DESC
),
current_employment AS (
    SELECT DISTINCT ON (customer_id)
        customer_id,
        industry_sector,
        position_title,
        employment_type,
        monthly_income,
        years_of_experience
    FROM {{ ref('stg_customer_employment') }}
    ORDER BY customer_id, is_current DESC, updated_at DESC, employment_id DESC
),
latest_version AS (
    SELECT
        customer_id,
        MAX(dbt_valid_from) AS max_valid_from
    FROM {{ ref('snp_customers') }}
    GROUP BY customer_id
)
SELECT
    s.dbt_scd_id AS customer_sk,
    s.customer_id,
    s.cif_number,
    s.managing_branch_id,
    b.branch_code,
    b.branch_name,
    s.full_name_hash,
    s.national_id_hash,
    s.phone_number_hash,
    s.email_hash,
    s.gender,
    s.customer_segment,
    s.credit_score,
    s.worst_debt_group,
    dgr.group_name AS worst_debt_group_name,
    dgr.is_npl AS is_customer_npl,
    s.kyc_status,
    s.onboarding_business_date,
    pa.ward_commune,
    pa.district,
    pa.province_code,
    p.province_name,
    p.region,
    ce.industry_sector,
    ce.position_title,
    ce.employment_type,
    ce.monthly_income,
    ce.years_of_experience,
    s.dbt_valid_from,
    s.dbt_valid_to,
    (s.dbt_valid_to IS NULL) AS is_current,
    (s.dbt_valid_to IS NOT NULL AND s.dbt_valid_from = lv.max_valid_from) AS is_hard_deleted
FROM {{ ref('snp_customers') }} s
JOIN latest_version lv
    ON s.customer_id = lv.customer_id
LEFT JOIN {{ ref('stg_debt_group_rules') }} dgr
    ON s.worst_debt_group = dgr.group_code
LEFT JOIN {{ ref('dim_branches') }} b
    ON s.managing_branch_id = b.branch_id
LEFT JOIN primary_address pa
    ON s.customer_id = pa.customer_id
LEFT JOIN {{ ref('stg_provinces') }} p
    ON pa.province_code = p.province_code
LEFT JOIN current_employment ce
    ON s.customer_id = ce.customer_id