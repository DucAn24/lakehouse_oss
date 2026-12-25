{{ config(properties=gold_properties()) }}

-- One row per day over whole calendar years spanning every date a fact table keys on.
with fact_dates as (
    select order_purchase_timestamp as ts from {{ source('silver', 'olist_orders') }}
    union all
    select review_creation_date from {{ source('silver', 'olist_order_reviews') }}
    union all
    select start_time from {{ source('silver', 'click_sessions') }}
    union all
    select order_time from {{ source('silver', 'click_orders') }}
    union all
    select event_timestamp from {{ source('silver', 'click_events') }}
    union all
    select review_time from {{ source('silver', 'click_reviews') }}
),

years as (
    -- 2016-2020 until any fact has a date
    select unnest(generate_series(cast(first_year as bigint), cast(last_year as bigint))) as year_number
    from (
        select
            coalesce(min(year(ts)), 2016) as first_year,
            coalesce(max(year(ts)), 2020) as last_year
        from fact_dates
    )
),

days as (
    select
        cast(
            unnest(
                generate_series(
                    make_date(cast(year_number as integer), 1, 1),
                    make_date(cast(year_number as integer), 12, 31),
                    interval 1 day
                )
            ) as date
        ) as full_date
    from years
)

select
    {{ date_key('full_date') }} as date_sk,
    full_date,
    cast(day(full_date) as integer) as day_of_month,
    cast(isodow(full_date) % 7 + 1 as integer) as day_of_week,  -- 1 = Sunday ... 7 = Saturday
    strftime(full_date, '%A') as day_name,
    cast(weekofyear(full_date) as integer) as week_of_year,  -- ISO week
    cast(month(full_date) as integer) as month_number,
    strftime(full_date, '%B') as month_name,
    cast(quarter(full_date) as integer) as quarter,
    cast(year(full_date) as integer) as year,
    isodow(full_date) in (6, 7) as is_weekend,
    strftime(full_date, '%Y-%m') as year_month,
    cast(year(full_date) as varchar) || '-Q' || cast(quarter(full_date) as varchar) as year_quarter,
    current_timestamp as etl_loaded_at
from days
