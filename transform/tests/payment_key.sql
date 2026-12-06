{{ config(severity='error', meta={
    'rule_id': 'PAYMENT_KEY', 'dataset': 'payments',
    'owner': 'Marketplace Data Engineering', 'affected_report': 'daily_payments'
}) }}

select event_date, order_id, payment_sequential, count(*) as records
from {{ source('landing', 'raw_payments') }}
group by event_date, order_id, payment_sequential having count(*) > 1
