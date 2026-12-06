{{ config(severity='error', meta={
    'rule_id': 'ITEM_KEY', 'dataset': 'items',
    'owner': 'Marketplace Data Engineering', 'affected_report': 'daily_payments'
}) }}

select event_date, order_id, order_item_id, count(*) as records
from {{ source('landing', 'raw_items') }}
group by event_date, order_id, order_item_id having count(*) > 1
