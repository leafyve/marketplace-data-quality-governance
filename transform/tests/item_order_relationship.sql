{{ config(severity='error', meta={
    'rule_id': 'ITEM_ORDER_RELATIONSHIP', 'dataset': 'items',
    'owner': 'Marketplace Data Engineering', 'affected_report': 'daily_payments'
}) }}

select i.event_date, i.order_id, i.order_item_id
from {{ source('landing', 'raw_items') }} i
left join {{ source('landing', 'raw_orders') }} o on i.event_date = o.event_date and i.order_id = o.order_id
where o.order_id is null
