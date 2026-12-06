{{ config(severity='warn', meta={
    'rule_id': 'RECONCILIATION_REVIEW', 'dataset': 'reconciliation',
    'owner': 'Finance Analytics', 'affected_report': 'daily_payments'
}) }}

select * from {{ ref('order_reconciliation') }}
where reconciliation_status = 'unexplained'
