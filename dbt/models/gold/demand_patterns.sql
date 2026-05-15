{{
    config(
        tags=["gold"]
    )
}}

select
    city,
    dayofweek(started_at)                                                      as day_of_week,
    hour(started_at)                                                            as hour_of_day,
    count(*)                                                                    as trip_count,
    avg(trip_duration_minutes)                                                  as avg_duration_minutes,
    avg(case when member_casual = 'member' then 1.0 else 0.0 end)              as member_share
from {{ source('silver', 'trips') }}
where started_at is not null
group by
    city,
    dayofweek(started_at),
    hour(started_at)
