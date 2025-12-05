{{ config(materialized='view') }}


with raw as (

    select
        account_id,
        customer_id,
        account_number::VARCHAR as account_number,
        account_type,
        account_status,
        open_date,
        close_date,
        branch_id,
        branch_name,
        interest_rate,
        minimum_balance,
        current_balance,
        currency,
        last_transaction_date
    from {{ source('raw','accounts') }}

)

select
    account_id,
    customer_id,
    account_number,
    upper(account_type) as account_type,
    upper(account_status) as account_status,
    open_date,
    close_date,
    branch_id,
    branch_name,
    interest_rate,
    minimum_balance,
    current_balance,
    currency,
    last_transaction_date,
    case
        when upper(account_status) = 'ACTIVE' then true
        else false
    end as is_active,
    case
        when upper(account_type) = 'DEPOSIT' then true
        else false
    end as is_deposit,
    'accounts.csv' as source_file
from raw