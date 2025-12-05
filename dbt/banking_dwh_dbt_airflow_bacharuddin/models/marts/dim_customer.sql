{{ config(materialized='table') }}


with cust as (
  select * from {{ ref('stg_customer') }}
),

acct_agg as (
  select
    customer_id,
    count(*) filter (where is_active) as active_account_count,
    count(*) as total_account_count,
    coalesce(sum(current_balance),0) as total_balance,
    min(open_date) as first_account_open_date
  from {{ ref('stg_account') }}
  where customer_id is not null and customer_id > 0
  group by customer_id
)

select
    c.customer_id,
    c.full_name,
    c.first_name,
    c.last_name,
    c.date_of_birth,
    c.age,
    c.gender,
    c.email,
    c.phone,
    c.city,
    c.province,
    c.postal_code,
    c.occupation,
    c.income_level,
    c.risk_rating,
    c.registration_date,
    c.last_updated,
    coalesce(a.active_account_count, 0) as active_account_count,
    coalesce(a.total_account_count, 0) as total_account_count,
    coalesce(a.total_balance, 0) as total_balance,
    a.first_account_open_date
from cust c
    left join acct_agg a on c.customer_id = a.customer_id