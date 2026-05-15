{{
    config(
        tags=["gold"]
    )
}}

with monthly as (
    select
        city,
        date_format(started_at, 'yyyy-MM')  as year_month,
        count(*)                             as trip_count
    from {{ source('silver', 'trips') }}
    where started_at is not null
    group by city, date_format(started_at, 'yyyy-MM')
)

select
    city,
    year_month,
    trip_count,
    case
        when lag(trip_count, 1) over (partition by city order by year_month) > 0
        then (
            trip_count
            - lag(trip_count, 1) over (partition by city order by year_month)
        ) * 100.0
          / lag(trip_count, 1) over (partition by city order by year_month)
        else null
    end                                                                         as mom_pct_change,
    case
        when lag(trip_count, 12) over (partition by city order by year_month) > 0
        then (
            trip_count
            - lag(trip_count, 12) over (partition by city order by year_month)
        ) * 100.0
          / lag(trip_count, 12) over (partition by city order by year_month)
        else null
    end                                                                         as yoy_pct_change
from monthly
