with base as (
    select distinct
        taxon_key,
        species_key,
        kingdom,
        phylum,
        class_name,
        order_name,
        family,
        genus,
        species,
        scientific_name,
        taxon_rank
    from {{ ref('stg_silver_occurrence') }}
)

select
    md5(concat_ws(
        '|',
        coalesce(cast(taxon_key as varchar), ''),
        coalesce(kingdom, ''),
        coalesce(family, ''),
        coalesce(genus, ''),
        coalesce(species, ''),
        coalesce(scientific_name, '')
    )) as species_dim_key,
    taxon_key,
    species_key,
    kingdom,
    phylum,
    class_name,
    order_name,
    family,
    genus,
    species,
    scientific_name,
    taxon_rank
from base
qualify row_number() over (partition by species_dim_key order by species nulls last, scientific_name nulls last) = 1
