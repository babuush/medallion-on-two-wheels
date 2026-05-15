{{
    config(
        tags=["gold"]
    )
}}

with trip_stats as (
    select
        city,
        count(*)                                                                        as total_trips,
        avg(trip_duration_minutes)                                                      as avg_duration_minutes,
        avg(case when member_casual  = 'member'       then 1.0 else 0.0 end)           as member_ratio,
        avg(case when rideable_type  = 'electric_bike' then 1.0 else 0.0 end)          as electric_share
    from {{ source('silver', 'trips') }}
    group by city
),

station_counts as (
    select city, count(*) as station_count
    from {{ source('silver', 'stations') }}
    group by city
),

rider_counts as (
    select home_city as city, count(*) as rider_count
    from {{ source('silver', 'riders') }}
    group by home_city
)

select
    t.city,
    t.total_trips,
    t.avg_duration_minutes,
    case
        when coalesce(sc.station_count, 0) > 0
        then t.total_trips * 1.0 / sc.station_count
        else 0.0
    end                                         as trips_per_station,
    t.member_ratio,
    t.electric_share,
    coalesce(sc.station_count, 0)               as station_count,
    coalesce(rc.rider_count, 0)                 as rider_count
from trip_stats t
left join station_counts sc on t.city = sc.city
left join rider_counts   rc on t.city = rc.city
