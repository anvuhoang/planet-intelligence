with base as (
    select distinct
        country_code,
        state_province,
        h3_res5,
        h3_res7,
        round(decimal_latitude, 2) as grid_lat,
        round(decimal_longitude, 2) as grid_lon
    from {{ ref('stg_silver_occurrence') }}
)

select
    md5(concat_ws(
        '|',
        coalesce(country_code, ''),
        coalesce(state_province, ''),
        coalesce(h3_res5, ''),
        coalesce(h3_res7, ''),
        cast(grid_lat as varchar),
        cast(grid_lon as varchar)
    )) as location_dim_key,
    country_code,
    state_province,
    h3_res5,
    h3_res7,
    grid_lat,
    grid_lon
from base
