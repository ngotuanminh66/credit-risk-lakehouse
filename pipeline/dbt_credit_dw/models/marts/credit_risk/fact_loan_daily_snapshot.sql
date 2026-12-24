-- (Incremental snapshot theo system_state.current_business_date, tính đầy đủ DPD, cờ is_npl, khấu trừ TSĐB, 
-- dự phòng cụ thể & dự phòng chung 0.75% theo TT11/2021/TT-NHNN):
{{
    config(
        materialized='incremental',
        unique_key='snapshot_key',
        incremental_strategy='delete+insert',
        indexes=[
            {'columns': ['snapshot_key'], 'unique': True},
            {'columns': ['snapshot_date', 'debt_group', 'branch_id']},
            {'columns': ['loan_id', 'snapshot_date']},
            {'columns': ['is_npl']}
        ]
    )
}}

WITH business_clock AS (
    SELECT COALESCE(MAX(current_business_date), CURRENT_DATE) AS snapshot_date
    FROM {{ ref('stg_system_state') }}
),
collateral_agg AS (
    SELECT
        loan_id,
        SUM(appraised_value) AS total_collateral_appraised_value,
        SUM(
            ROUND(appraised_value * (nhnn_deduction_rate / 100.0), 2)
        ) AS deductible_collateral_value
    FROM {{ ref('stg_collaterals') }}
    WHERE status IN ('PLEDGED', 'REVALUED')
    GROUP BY loan_id
),
current_customers AS (
    SELECT
        customer_id,
        customer_sk
    FROM {{ ref('dim_customers_scd2') }}
    WHERE is_current = TRUE
),
base_snapshot AS (
    SELECT
        md5(bc.snapshot_date::text || '-' || lc.loan_id::text) AS snapshot_key,
        bc.snapshot_date,
        lc.loan_id,
        lc.contract_no,
        lc.customer_id,
        cc.customer_sk,
        lc.product_id,
        lc.branch_id,
        b.province_code,
        b.region,
        lc.status AS contract_status,
        lc.disbursed_amount,
        lc.outstanding_principal,
        lc.accrued_interest,
        lc.annual_interest_rate,
        lc.days_past_due,
        lc.debt_group,
        dgr.group_name AS debt_group_name,
        dgr.is_npl,
        dgr.specific_provision_rate,
        lp.general_provision_rate,
        COALESCE(ca.total_collateral_appraised_value, 0.00)::numeric(18, 2) AS collateral_appraised_value,
        COALESCE(ca.deductible_collateral_value, 0.00)::numeric(18, 2) AS deductible_collateral_value,
        -- Dự phòng cụ thể TT11/NHNN: MAX(0, Dư nợ - Giá trị TSĐB được khấu trừ) * Tỷ lệ dự phòng nhóm nợ
        CASE
            WHEN lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED') THEN
                ROUND(
                    GREATEST(0.00, lc.outstanding_principal - COALESCE(ca.deductible_collateral_value, 0.00))
                    * (dgr.specific_provision_rate / 100.0),
                    2
                )
            ELSE 0.00
        END::numeric(18, 2) AS specific_provision_amount,
        -- Dự phòng chung TT11/NHNN: 0.75% trên tổng dư nợ Nhóm 1 đến Nhóm 4 đang hoạt động
        CASE
            WHEN lc.status IN ('ACTIVE', 'OVERDUE', 'RESTRUCTURED')
             AND lc.debt_group BETWEEN 1 AND 4 THEN
                ROUND(lc.outstanding_principal * (lp.general_provision_rate / 100.0), 2)
            ELSE 0.00
        END::numeric(18, 2) AS general_provision_amount
    FROM {{ ref('stg_loan_contracts') }} lc
    CROSS JOIN business_clock bc
    JOIN {{ ref('stg_debt_group_rules') }} dgr
        ON lc.debt_group = dgr.group_code
    JOIN {{ ref('dim_loan_products') }} lp
        ON lc.product_id = lp.product_id
    JOIN {{ ref('dim_branches') }} b
        ON lc.branch_id = b.branch_id
    LEFT JOIN collateral_agg ca
        ON lc.loan_id = ca.loan_id
    LEFT JOIN current_customers cc
        ON lc.customer_id = cc.customer_id
)
SELECT
    *,
    (specific_provision_amount + general_provision_amount)::numeric(18, 2) AS total_provision_amount,
    CURRENT_TIMESTAMP AS dw_loaded_at
FROM base_snapshot