{% snapshot stations_scd2 %}

{{
    config(
        unique_key="station_sk",
        strategy="check",
        check_cols=["lat", "lng", "station_name"],
        invalidate_hard_deletes=True,
    )
}}

-- SCD2 history for silver.stations. Each time lat, lng, or station_name
-- changes (e.g., a station is relocated or renamed), a new row is inserted
-- with updated dbt_valid_from and the prior row's dbt_valid_to is set.
-- silver.stations itself stays as the current-state view.
select
    station_sk,
    source_station_id,
    station_name,
    city,
    operator_sk,
    lat,
    lng,
    first_seen_at,
    last_seen_at
from {{ source('silver', 'stations') }}

{% endsnapshot %}
