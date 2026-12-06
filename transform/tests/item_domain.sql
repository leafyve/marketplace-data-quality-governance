{{ config(severity='error', meta={
    'rule_id': 'ITEM_DOMAIN', 'dataset': 'items',
    'owner': 'Marketplace Data Engineering', 'affected_report': 'daily_payments'
}) }}

select * from {{ source('landing', 'raw_items') }}
where order_item_id < 1 or price < 0 or freight_value < 0
