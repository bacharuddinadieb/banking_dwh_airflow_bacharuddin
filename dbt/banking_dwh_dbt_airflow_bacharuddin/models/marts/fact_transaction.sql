{{ config(materialized='table') }}


with tx as (

    select
        t.transaction_id,
        t.account_id,
        t.transaction_date,
        t.transaction_time,
        t.transaction_type,
        t.signed_amount,
        t.raw_amount,
        t.balance_after,
        t.merchant_name,
        t.merchant_category,
        t.channel,
        t.location,
        t.description,
        t.status,
        t.is_credit,
        t.is_debit
    from {{ ref('stg_transaction') }} t

),

acct as (

    select
        account_id,
        customer_id,
        account_number,
        account_type,
        branch_id,
        branch_name
    from {{ ref('stg_account') }}

),

cust as (

    select
        customer_id,
        full_name,
        email,
        city,
        province,
        income_level,
        risk_rating
    from {{ ref('dim_customer') }}

)

select
    t.transaction_id,
    t.account_id,
    a.customer_id,
    a.account_number,
    a.account_type,
    a.branch_id,
    a.branch_name,
    t.transaction_date as trx_date,
    t.transaction_time as trx_time,
    t.transaction_type,
    t.signed_amount as amount,
    t.raw_amount as amount_positive,
    t.balance_after,
    t.merchant_name,
    t.merchant_category,
    t.channel,
    t.location,
    t.description,
    t.status,
    t.is_credit,
    t.is_debit,
    c.full_name as customer_name,
    c.email as customer_email,
    c.city as customer_city,
    c.province as customer_province,
    c.income_level as customer_income_level,
    c.risk_rating as customer_risk_rating
from tx t
    left join acct a on t.account_id = a.account_id
    left join cust c on a.customer_id = c.customer_id