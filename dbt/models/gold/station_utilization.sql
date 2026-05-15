{{
    config(
        tags=["gold"]
    )
}}

with starts as (
    select
        city,
        station_start_sk   as station_sk,
        count(*)           as starts_count
    from {{ source('silver', 'trips') }}
    where station_start_sk is not null
    group by city, station_start_sk
),

ends as (
    select
        city,
        station_end_sk     as station_sk,
        count(*)           as ends_count
    from {{ source('silver', 'trips') }}
    where station_end_sk is not null
    group by city, station_end_sk
),

joined as (
    select
        s.city,
        s.station_sk,
        s.station_name,
        coalesce(st.starts_count, 0)                       as starts_count,
        coalesce(e.ends_count, 0)                          as ends_count,
        coalesce(st.starts_count, 0)
            + coalesce(e.ends_count, 0)                    as total_count
    from {{ source('silver', 'stations') }} s
    left join starts  st on s.city = st.city and s.station_sk = st.station_sk
    left join ends     e on s.city = e.city  and s.station_sk = e.station_sk
)

select
    city,
    station_sk,
    station_name,
    starts_count,
    ends_count,
    total_count,
    case
        when total_count > 0
        then cast(starts_count - ends_count as double) / total_count
        else null
    end                                                                         as imbalance_ratio,
    row_number() over (partition by city order by total_count desc)             as utilization_rank,
    -- NTILE window replaces the driver-side count() denominator in the
    -- PySpark version (Step 9 A4 deferred item).
    ntile(10)      over (partition by city order by total_count desc)           as utilization_decile
from joined
