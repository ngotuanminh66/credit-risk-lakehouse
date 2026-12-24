{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['branch_id'], 'unique': True},
            {'columns': ['province_code']}
        ]
    )
}}

SELECT
    b.branch_id,
    b.branch_code,
    b.branch_name,
    b.province_code,
    p.province_name,
    p.region,
    p.is_municipality,
    b.address AS branch_address,
    b.is_active,
    b.updated_at
FROM {{ ref('stg_branches') }} b
LEFT JOIN {{ ref('stg_provinces') }} p
    ON b.province_code = p.province_code