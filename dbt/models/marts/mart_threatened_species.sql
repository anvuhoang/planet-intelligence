select
    s.canonical_species,
    any_value(s.kingdom) as kingdom,
    coalesce(any_value(s.class_name), 'Unknown') as class_name,
    coalesce(any_value(s.family), 'Unknown') as family,
    any_value(s.iucn_code) as iucn_code,
    any_value(s.iucn_category) as iucn_category,
    count(*) as observation_count,
    count(distinct f.h3_res5) as h3_cell_count,
    count(distinct l.state_province) filter (where l.state_province != 'Unknown') as province_count,
    any_value(l.state_province) filter (where l.state_province != 'Unknown') as sample_province,
    max(f.observed_year) as latest_observed_year
from {{ ref('fact_observation') }} f
join {{ ref('dim_species') }} s on f.species_dim_key = s.species_dim_key
join {{ ref('dim_location') }} l on f.location_dim_key = l.location_dim_key
where s.is_threatened and s.canonical_species is not null
group by 1
