with totals as (
    select
        o.event_date, o.order_id, o.order_status,
        coalesce(i.item_rows, 0) as item_rows,
        coalesce(p.payment_rows, 0) as payment_rows,
        coalesce(i.expected_brl, 0) as expected_brl,
        coalesce(p.recorded_brl, 0) as recorded_brl
    from {{ source('landing', 'raw_orders') }} o
    left join {{ ref('items_per_order') }} i on o.event_date = i.event_date and o.order_id = i.order_id
    left join {{ ref('payments_per_order') }} p on o.event_date = p.event_date and o.order_id = p.order_id
), differences as (
    select *, recorded_brl - expected_brl as difference_brl
    from totals
)
select *,
    case
        when (item_rows = 0 or payment_rows = 0) and order_status = 'delivered' then 'missing_delivered_side'
        when difference_brl = 0 then 'matched'
        when order_status in ('canceled', 'unavailable') then 'cancelled_or_unavailable'
        when order_status = 'delivered' and abs(difference_brl) >= 10 then 'material_delivered'
        else 'unexplained'
    end as reconciliation_status
from differences
