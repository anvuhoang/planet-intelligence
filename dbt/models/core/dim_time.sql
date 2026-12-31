with base as (
    select distinct
        observed_date,
        observed_year,
        observed_month,
        observed_day
    from {{ ref('stg_silver_occurrence') }}
)

select
    md5(concat_ws(
        '|',
        coalesce(cast(observed_year as varchar), ''),
        coalesce(cast(observed_month as varchar), ''),
        coalesce(cast(observed_day as varchar), '')
    )) as time_dim_key,
    observed_date,
    observed_year,
    observed_month,
    observed_day,
    case
        when observed_month is not null then cast(((observed_month - 1) // 3) + 1 as integer)
        else null
    end as quarter,
    case
        when observed_month in (12, 1, 2) then 'Winter'
        when observed_month in (3, 4, 5) then 'Spring'
        when observed_month in (6, 7, 8) then 'Summer'
        when observed_month in (9, 10, 11) then 'Autumn'
        else 'Unknown'
    end as season
from base
