{{ config(materialized='view') }}

with raw as (
  select
    customer_id,
    first_name,
    last_name,
    concat(first_name, ' ', last_name) as full_name,
    date_of_birth,
    gender,
    lower(email) as email,
    regexp_replace(coalesce(phone,''), '[^0-9]', '')::VARCHAR as phone,
    address,
    lower(city) as city,
    lower(province) as province,
    postal_code::VARCHAR as postal_code,
    occupation,
    income_level,
    risk_rating,
    registration_date,
    last_updated
  from {{ source('raw','customers') }}
)

select
    customer_id,
    first_name,
    last_name,
    full_name,
    date_of_birth,
    case
        when date_of_birth is not null then cast(
            date_part (
                'year',
                age (
                    coalesce(last_updated, current_date),
                    date_of_birth
                )
            ) as integer
        )
        else null
    end as age,
    gender,
    email,
    phone,
    address,
    city,
    province,
    postal_code,
    occupation,
    income_level,
    risk_rating,
    registration_date,
    last_updated,
    'customers.csv' as source_file
from raw