with obs_monthly as (
    select
        f.h3_res5,
        f.observed_year,
        f.observed_month,
        any_value(l.state_province) as primary_province,
        count(*) as observation_count,
        count(distinct s.canonical_species) as distinct_species_count,
        count(distinct s.canonical_species) filter (where s.is_threatened) as threatened_species_count
    from {{ ref('fact_observation') }} f
    join {{ ref('dim_species') }} s on f.species_dim_key = s.species_dim_key
    join {{ ref('dim_location') }} l on f.location_dim_key = l.location_dim_key
    where f.h3_res5 is not null
      and f.observed_year is not null
      and f.observed_month is not null
    group by 1, 2, 3
)

select
    c.climate_month_key,
    c.h3_res5,
    o.primary_province,
    c.climate_year,
    c.climate_month,
    c.avg_temp_c,
    c.min_temp_c,
    c.max_temp_c,
    c.total_precip_mm,
    c.rainy_days,
    o.observation_count,
    o.distinct_species_count,
    o.threatened_species_count
from {{ ref('stg_silver_climate') }} c
join obs_monthly o
    on c.h3_res5 = o.h3_res5
   and c.climate_year = o.observed_year
   and c.climate_month = o.observed_month
