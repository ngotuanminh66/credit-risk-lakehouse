-- (đảm bảo trích lập dự phòng và DPD không bao giờ âm)
SELECT
    snapshot_key,
    loan_id,
    days_past_due,
    specific_provision_amount,
    general_provision_amount,
    total_provision_amount
FROM {{ ref('fact_loan_daily_snapshot') }}
WHERE days_past_due < 0
   OR specific_provision_amount < 0
   OR general_provision_amount < 0
   OR total_provision_amount < 0