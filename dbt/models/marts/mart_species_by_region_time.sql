select
    l.state_province,
    f.observed_year,
    f.observed_month,
    s.kingdom,
    coalesce(s.family, 'Unknown') as family,
    count(*) as observation_count,
    count(distinct s.species) as distinct_species_count,
    count(distinct s.genus) as distinct_genus_count,
    sum(f.individual_count) as total_individuals
from {{ ref('fact_observation') }} f
join {{ ref('dim_location') }} l on f.location_dim_key = l.location_dim_key
join {{ ref('dim_species') }} s on f.species_dim_key = s.species_dim_key
group by 1, 2, 3, 4, 5
