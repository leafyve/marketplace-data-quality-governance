{{ config(severity='error', meta={
    'rule_id': 'ORDER_KEY', 'dataset': 'orders',
    'owner': 'Marketplace Data Engineering', 'affected_report': 'daily_payments'
}) }}

select event_date, order_id, count(*) over (partition by order_id) as records
from {{ source('landing', 'raw_orders') }}
qualify records > 1
