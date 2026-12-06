{{ config(severity='error', meta={
    'rule_id': 'PAYMENT_DOMAIN', 'dataset': 'payments',
    'owner': 'Marketplace Data Engineering', 'affected_report': 'daily_payments'
}) }}

select * from {{ source('landing', 'raw_payments') }}
where payment_sequential < 1 or payment_value < 0
   or (payment_type = 'not_defined' and payment_value <> 0)
