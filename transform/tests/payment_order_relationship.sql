{{ config(severity='error', meta={
    'rule_id': 'PAYMENT_ORDER_RELATIONSHIP', 'dataset': 'payments',
    'owner': 'Marketplace Data Engineering', 'affected_report': 'daily_payments'
}) }}

select p.event_date, p.order_id, p.payment_sequential
from {{ source('landing', 'raw_payments') }} p
left join {{ source('landing', 'raw_orders') }} o on p.event_date = o.event_date and p.order_id = o.order_id
where o.order_id is null
