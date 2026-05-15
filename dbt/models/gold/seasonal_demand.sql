{{
    config(
        tags=["gold"]
    )
}}

select
    city,
    year(started_at)                                                            as year,
    quarter(started_at)                                                         as quarter,
    count(*)                                                                    as trip_count,
    avg(trip_duration_minutes)                                                  as avg_duration_minutes,
    avg(case when member_casual = 'member' then 1.0 else 0.0 end)              as member_share
from {{ source('silver', 'trips') }}
where started_at is not null
group by
    city,
    year(started_at),
    quarter(started_at)
