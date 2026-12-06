{{ config(severity='error', meta={
    'rule_id': 'ORDER_STATUS', 'dataset': 'orders',
    'owner': 'Marketplace Data Engineering', 'affected_report': 'daily_payments'
}) }}

select event_date, order_id, order_status
from {{ source('landing', 'raw_orders') }}
where order_status not in ('approved','canceled','created','delivered','invoiced','processing','shipped','unavailable')
