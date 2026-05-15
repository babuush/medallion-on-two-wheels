{{
    config(
        tags=["gold"]
    )
}}

with monthly as (
    select
        city,
        date_format(started_at, 'yyyy-MM')  as year_month,
        rideable_type,
        count(*)                             as trip_count
    from {{ source('silver', 'trips') }}
    where started_at is not null
      and rideable_type is not null
    group by city, date_format(started_at, 'yyyy-MM'), rideable_type
),

month_totals as (
    select
        city,
        year_month,
        sum(trip_count)  as month_total
    from monthly
    group by city, year_month
)

select
    m.city,
    m.year_month,
    m.rideable_type,
    m.trip_count,
    case
        when mt.month_total > 0
        then m.trip_count * 100.0 / mt.month_total
        else 0.0
    end                 as share_pct
from monthly m
join month_totals mt
    on m.city = mt.city and m.year_month = mt.year_month
