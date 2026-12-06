select event_date, order_id, count(*) as payment_rows, sum(payment_value) as recorded_brl
from {{ source('landing', 'raw_payments') }}
group by event_date, order_id
