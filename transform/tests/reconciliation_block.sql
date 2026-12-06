{{ config(severity='error', meta={
    'rule_id': 'RECONCILIATION_BLOCK', 'dataset': 'reconciliation',
    'owner': 'Finance Analytics', 'affected_report': 'daily_payments'
}) }}

select * from {{ ref('order_reconciliation') }}
where reconciliation_status in ('missing_delivered_side', 'material_delivered')
