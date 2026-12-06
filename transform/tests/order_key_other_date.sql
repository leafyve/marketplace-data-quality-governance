{{ config(severity='error', meta={
    'rule_id': 'ORDER_KEY_OTHER_DATE', 'dataset': 'orders',
    'owner': 'Marketplace Data Engineering', 'affected_report': 'daily_payments'
}) }}

select o.event_date, o.order_id, u.event_date as accepted_event_date
from {{ source('landing', 'raw_orders') }} o
join {{ source('landing', 'unaffected_order_keys') }} u on o.order_id = u.order_id
