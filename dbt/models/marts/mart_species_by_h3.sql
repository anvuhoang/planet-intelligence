select
    f.h3_res5,
    any_value(l.state_province) as primary_province,
    avg(f.decimal_latitude) as avg_latitude,
    avg(f.decimal_longitude) as avg_longitude,
    count(*) as observation_count,
    count(distinct s.canonical_species) as distinct_species_count,
    count(distinct s.family) as distinct_family_count,
    count(distinct s.canonical_species) filter (where s.is_threatened) as threatened_species_count,
    count(*) filter (where s.is_threatened) as threatened_observation_count,
    sum(f.individual_count) as total_individuals
from {{ ref('fact_observation') }} f
join {{ ref('dim_species') }} s on f.species_dim_key = s.species_dim_key
join {{ ref('dim_location') }} l on f.location_dim_key = l.location_dim_key
group by 1
