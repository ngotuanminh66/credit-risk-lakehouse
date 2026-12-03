{% snapshot snp_customers %}

{{
    config(
        target_database='credit_marts',
        unique_key='customer_id',
        strategy='check', -- Chiến lược phát hiện thay đổi
        check_cols=['credit_score', 'worst_debt_group', 'kyc_status', 'customer_segment'], -- Chỉ khi 1 trong 4 cột trên thay đổi giá trị thì dbt mới tính là "có thay đổi"
        invalidate_hard_delete=true -- Nếu khách hàng bị xóa ở nguồn, tự động đóng bản ghi này
    )
}}

SELECT 
    customer_id,
    cif_number,
    managing_branch_id,
    credit_score,
    worst_debt_group,
    kyc_status,
    updated_at,
    customer_segment
FROM {{source('staging', 'stg_customers')}}

{% endsnapshot %}