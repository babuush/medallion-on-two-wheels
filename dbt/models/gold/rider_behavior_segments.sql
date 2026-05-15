{{
    config(
        tags=["gold"]
    )
}}

with trips_enriched as (
    select
        t.city,
        r.rider_type,
        t.rider_sk,
        t.trip_duration_minutes,
        (dayofweek(t.started_at) between 2 and 6)                      as is_weekday,
        (hour(t.started_at) >= 6  and hour(t.started_at) < 10)        as is_am_peak,
        (hour(t.started_at) >= 16 and hour(t.started_at) < 20)        as is_pm_peak
    from {{ source('silver', 'trips') }} t
    inner join {{ source('silver', 'riders') }} r
        on t.rider_sk = r.rider_sk
    where t.rider_sk is not null
),

trip_aggs as (
    select
        city,
        rider_type,
        count(*)                                                                as trip_count,
        avg(trip_duration_minutes)                                              as avg_trip_duration_minutes,
        count(distinct rider_sk)                                                as active_rider_count,
        avg(case when is_weekday  then 1.0 else 0.0 end)                       as weekday_pct_raw,
        avg(case when is_am_peak  then 1.0 else 0.0 end)                       as am_peak_pct_raw,
        avg(case when is_pm_peak  then 1.0 else 0.0 end)                       as pm_peak_pct_raw
    from trips_enriched
    group by city, rider_type
),

pool_counts as (
    select
        home_city   as city,
        rider_type,
        count(*)    as rider_count
    from {{ source('silver', 'riders') }}
    group by home_city, rider_type
)

select
    p.city,
    p.rider_type,
    p.rider_count,
    coalesce(a.trip_count, 0)                                                   as trip_count,
    coalesce(a.avg_trip_duration_minutes, 0.0)                                  as avg_trip_duration_minutes,
    case
        when p.rider_count > 0
        then coalesce(a.trip_count, 0) * 1.0 / p.rider_count
        else 0.0
    end                                                                         as avg_trips_per_rider,
    coalesce(a.weekday_pct_raw, 0.0)  * 100.0                                  as weekday_trip_pct,
    (1.0 - coalesce(a.weekday_pct_raw, 0.0)) * 100.0                           as weekend_trip_pct,
    coalesce(a.am_peak_pct_raw, 0.0)  * 100.0                                  as am_peak_trip_pct,
    coalesce(a.pm_peak_pct_raw, 0.0)  * 100.0                                  as pm_peak_trip_pct
from pool_counts p
left join trip_aggs a
    on p.city = a.city and p.rider_type = a.rider_type
