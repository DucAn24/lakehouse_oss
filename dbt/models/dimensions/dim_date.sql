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
    {% if target.type == 'spark' %}
    select explode(sequence(cast(first_year as integer), cast(last_year as integer))) as year_number
    {% else %}
    select unnest(generate_series(cast(first_year as bigint), cast(last_year as bigint))) as year_number
    {% endif %}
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
            {% if target.type == 'spark' %}
            explode(
                sequence(
                    make_date(cast(year_number as integer), 1, 1),
                    make_date(cast(year_number as integer), 12, 31),
                    interval 1 day
                )
            )
            {% else %}
            unnest(
                generate_series(
                    make_date(cast(year_number as integer), 1, 1),
                    make_date(cast(year_number as integer), 12, 31),
                    interval 1 day
                )
            )
            {% endif %}
            as date
        ) as full_date
    from years
)

select
    {{ date_key('full_date') }} as date_sk,
    full_date,
    cast(day(full_date) as integer) as day_of_month,
    {% if target.type == 'spark' %}
    cast(dayofweek(full_date) as integer) as day_of_week,  -- 1 = Sunday ... 7 = Saturday
    date_format(full_date, 'EEEE') as day_name,
    {% else %}
    cast(isodow(full_date) % 7 + 1 as integer) as day_of_week,  -- 1 = Sunday ... 7 = Saturday
    strftime(full_date, '%A') as day_name,
    {% endif %}
    cast(weekofyear(full_date) as integer) as week_of_year,  -- ISO week
    cast(month(full_date) as integer) as month_number,
    {% if target.type == 'spark' %}
    date_format(full_date, 'MMMM') as month_name,
    {% else %}
    strftime(full_date, '%B') as month_name,
    {% endif %}
    cast(quarter(full_date) as integer) as quarter,
    cast(year(full_date) as integer) as year,
    {% if target.type == 'spark' %}
    dayofweek(full_date) in (1, 7) as is_weekend,
    date_format(full_date, 'yyyy-MM') as year_month,
    {% else %}
    isodow(full_date) in (6, 7) as is_weekend,
    strftime(full_date, '%Y-%m') as year_month,
    {% endif %}
    concat(cast(year(full_date) as {{ dbt.type_string() }}), '-Q', cast(quarter(full_date) as {{ dbt.type_string() }})) as year_quarter,
    current_timestamp as etl_loaded_at
from days
