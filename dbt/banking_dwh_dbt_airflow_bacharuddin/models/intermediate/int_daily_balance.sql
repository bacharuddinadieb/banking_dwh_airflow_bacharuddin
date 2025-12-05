{{ config(materialized='table') }}


with tx_closing as (
  select
    t.transaction_id,
    t.account_id,
    t.transaction_date as day,
    t.transaction_time,
    t.balance_after,
    row_number() over (partition by t.account_id, t.transaction_date order by t.transaction_time desc nulls last) as rn
  from {{ ref('stg_transaction') }} t
  where t.transaction_date is not null
),

closing_per_day as (
  select account_id, day, balance_after as closing_balance
  from tx_closing
  where rn = 1
),

account_ranges as (
  select
    a.account_id,
    a.open_date,
    a.last_transaction_date
  from {{ ref('stg_account') }} a
  where a.open_date is not null and a.last_transaction_date is not null
),

account_calendar as (
  select
    ar.account_id,
    cast(unnest(generate_series(ar.open_date, ar.last_transaction_date, interval '1 day')) as date) as day
  from account_ranges ar
  where ar.open_date <= ar.last_transaction_date
),

daily_base as (
  select ac.account_id, ac.day, cp.closing_balance
  from account_calendar ac
  left join closing_per_day cp on ac.account_id = cp.account_id and ac.day = cp.day
),

daily_filled as (
  select
    account_id,
    day,
    coalesce(
      closing_balance,
      max(closing_balance) over (partition by account_id order by day rows between unbounded preceding and 1 preceding)
    ) as closing_balance
  from daily_base
  order by account_id, day
),

final as (
  select
    df.account_id,
    df.day as balance_date,
    lag(df.closing_balance) over (partition by df.account_id order by df.day) as opening_balance,
    df.closing_balance as closing_balance,
    coalesce((
      select sum(signed_amount) from {{ ref('stg_transaction') }} t
      where t.account_id = df.account_id and t.transaction_date = df.day
    ), 0) as net_activity
  from daily_filled df
)

select
    account_id,
    balance_date,
    opening_balance,
    closing_balance,
    net_activity,
    case
        when opening_balance is not null then opening_balance + net_activity
        else closing_balance
    end as computed_closing_balance
from final
order by account_id, balance_date