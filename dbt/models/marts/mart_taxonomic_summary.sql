select
    s.kingdom,
    coalesce(s.phylum, 'Unknown') as phylum,
    coalesce(s.class_name, 'Unknown') as class_name,
    coalesce(s.order_name, 'Unknown') as order_name,
    coalesce(s.family, 'Unknown') as family,
    count(*) as observation_count,
    count(distinct s.canonical_species) as distinct_species_count,
    count(distinct s.canonical_species) filter (where s.is_threatened) as threatened_species_count,
    count(distinct s.genus) as distinct_genus_count,
    sum(f.individual_count) as total_individuals
from {{ ref('fact_observation') }} f
join {{ ref('dim_species') }} s on f.species_dim_key = s.species_dim_key
group by 1, 2, 3, 4, 5
