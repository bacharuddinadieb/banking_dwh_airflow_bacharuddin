{{ config(materialized='view') }}

with raw as (
  select
    transaction_id,
    account_id,
    transaction_date,
    cast(transaction_time as time) as transaction_time,
    transaction_type,
    amount,
    balance_after,
    nullif(merchant_name,'') as merchant_name,
    lower(nullif(merchant_category,'')) as merchant_category,
    lower(nullif(channel,'')) as channel,
    lower(nullif(location,'')) as location,
    nullif(description,'') as description,
    nullif(status,'') as status
  from {{ source('raw','transactions') }}
)

select
    transaction_id,
    account_id,
    transaction_date,
    transaction_time,
    transaction_type,
    amount as raw_amount,
    case
        when lower(transaction_type) in (
            'withdrawal',
            'transfer out',
            'payment'
        ) then - abs(amount)
        when lower(transaction_type) in ('deposit', 'transfer in') then abs(amount)
        else amount
    end as signed_amount,
    balance_after,
    merchant_name,
    merchant_category,
    channel,
    location,
    description,
    status,
    case
        when lower(transaction_type) in ('deposit', 'transfer in') then true
        else false
    end as is_credit,
    case
        when lower(transaction_type) in (
            'withdrawal',
            'transfer out',
            'payment'
        ) then true
        else false
    end as is_debit,
    'transactions.csv' as source_file
from raw