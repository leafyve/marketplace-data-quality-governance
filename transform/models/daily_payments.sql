select
    d.event_date,
    count(o.order_id) as order_count,
    coalesce(sum(expected_brl), 0) as expected_brl,
    coalesce(sum(recorded_brl), 0) as recorded_brl,
    sum(case when order_status not in ('canceled', 'unavailable') then recorded_brl else 0 end) as eligible_brl,
    coalesce(sum(difference_brl), 0) as signed_difference_brl,
    sum(case when reconciliation_status in ('unexplained', 'material_delivered', 'missing_delivered_side')
             then abs(difference_brl) else 0 end) as unexplained_brl,
    sum(case when reconciliation_status in ('unexplained', 'material_delivered', 'missing_delivered_side')
             then 1 else 0 end) as unexplained_orders
from {{ source('landing', 'report_dates') }} d
left join {{ ref('order_reconciliation') }} o on d.event_date = o.event_date
group by d.event_date
