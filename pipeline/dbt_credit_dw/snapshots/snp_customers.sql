{% snapshot snp_customers %}

{{
    config(
        target_schema='staging',
        unique_key='customer_id',
        strategy='check',
        check_cols=['credit_score', 'worst_debt_group', 'kyc_status', 'customer_segment'],
        invalidate_hard_deletes=true
    )
}}

SELECT
    customer_id,
    cif_number,
    managing_branch_id,
    full_name_hash,
    date_of_birth_hash,
    gender,
    national_id_hash,
    phone_number_hash,
    email_hash,
    customer_segment,
    credit_score,
    worst_debt_group,
    kyc_status,
    onboarding_business_date,
    created_at,
    updated_at
FROM {{ ref('stg_customers') }}

{% endsnapshot %}