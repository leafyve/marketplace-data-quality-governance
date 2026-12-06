{{ config(severity='error', meta={
    'rule_id': 'PAYMENT_TYPE', 'dataset': 'payments',
    'owner': 'Marketplace Data Engineering', 'affected_report': 'daily_payments'
}) }}

select event_date, order_id, payment_type
from {{ source('landing', 'raw_payments') }}
where payment_type not in ('boleto','credit_card','debit_card','voucher','not_defined')
