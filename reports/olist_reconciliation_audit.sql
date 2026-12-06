-- Both child feeds are reduced to one row per order before either join.
-- Leave a missing monetary side NULL throughout the independent audit.
create temp view audit_order_totals as
with items as (
    select order_id, count(*) as item_rows,
           count(*) - count(distinct order_item_id) as duplicate_item_rows,
           sum(price) as item_price_total_brl, sum(freight_value) as freight_total_brl
    from source_items
    group by order_id
), payments as (
    select order_id, count(*) as payment_rows,
           count(*) - count(distinct payment_sequential) as duplicate_payment_rows,
           sum(payment_value) as payment_total_brl
    from source_payments
    group by order_id
), orders as (
    select order_id, event_date, order_status,
           count(*) over (partition by order_id) as order_rows
    from source_orders
)
select
    o.order_id, o.event_date, o.order_status,
    i.item_price_total_brl, i.freight_total_brl,
    i.item_price_total_brl + i.freight_total_brl as expected_total_brl,
    p.payment_total_brl,
    p.payment_total_brl - (i.item_price_total_brl + i.freight_total_brl) as signed_difference_brl,
    abs(signed_difference_brl) as absolute_difference_brl,
    o.order_rows, coalesce(i.item_rows, 0) as item_rows, coalesce(p.payment_rows, 0) as payment_rows,
    coalesce(i.duplicate_item_rows, 0) as duplicate_item_rows,
    coalesce(p.duplicate_payment_rows, 0) as duplicate_payment_rows
from orders o
left join items i using (order_id)
left join payments p using (order_id);

create temp view audit_blocked_orders as
select *,
    case
        when item_rows = 0 and payment_rows = 0 then 'missing_both'
        when item_rows = 0 then 'missing_items'
        when payment_rows = 0 then 'missing_payments'
        when signed_difference_brl > 0 then 'payments_above_expected'
        else 'payments_below_expected'
    end as investigation_classification,
    case
        when item_rows = 0 or payment_rows = 0 then 'missing_delivered_side'
        else 'material_delivered'
    end as gate_reason,
    concat_ws('|', 'RECONCILIATION_BLOCK',
        case when order_rows > 1 then 'ORDER_KEY' end,
        case when duplicate_item_rows > 0 then 'ITEM_KEY' end,
        case when duplicate_payment_rows > 0 then 'PAYMENT_KEY' end
    ) as triggered_rules
from audit_order_totals
where order_status = 'delivered'
  and (item_rows = 0 or payment_rows = 0 or absolute_difference_brl >= 10.00);
