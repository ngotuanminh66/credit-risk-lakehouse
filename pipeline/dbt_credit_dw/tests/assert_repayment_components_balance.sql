-- (bắt mọi sai lệch nếu amount <> principal + interest + penalty):
SELECT
    repayment_id,
    amount,
    principal_amount + interest_amount + penalty_amount AS computed_sum
FROM {{ ref('fact_loan_repayments') }}
WHERE amount <> (principal_amount + interest_amount + penalty_amount)