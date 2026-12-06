select event_date, order_id, count(*) as item_rows, sum(price + freight_value) as expected_brl
from {{ source('landing', 'raw_items') }}
group by event_date, order_id
