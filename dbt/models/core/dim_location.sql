with base as (
    select distinct
        country_code,
        state_province,
        round(decimal_latitude, 2) as grid_lat,
        round(decimal_longitude, 2) as grid_lon
    from {{ ref('stg_silver_occurrence') }}
)

select
    md5(concat_ws(
        '|',
        coalesce(country_code, ''),
        coalesce(state_province, ''),
        cast(grid_lat as varchar),
        cast(grid_lon as varchar)
    )) as location_dim_key,
    country_code,
    state_province,
    grid_lat,
    grid_lon
from base
