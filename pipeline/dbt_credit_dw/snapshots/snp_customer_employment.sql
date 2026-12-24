{% snapshot snp_customer_employment %}

{{
    config(
        target_schema='staging',
        unique_key='employment_id',
        strategy='check',
        check_cols=['monthly_income', 'employment_type', 'is_current'],
        invalidate_hard_deletes=true
    )
}}

SELECT
    employment_id,
    customer_id,
    company_name_hash,
    industry_sector,
    position_title,
    employment_type,
    monthly_income,
    years_of_experience,
    is_current,
    updated_at
FROM {{ ref('stg_customer_employment') }}

{% endsnapshot %}