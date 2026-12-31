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
        canonical_species,
        is_synonym_or_infraspecific,
        scientific_name,
        taxon_rank
    from {{ ref('stg_silver_occurrence') }}
),

deduped as (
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
        coalesce(species_key, taxon_key) as accepted_taxon_key,
        kingdom,
        phylum,
        class_name,
        order_name,
        family,
        genus,
        species,
        canonical_species,
        is_synonym_or_infraspecific,
        scientific_name,
        taxon_rank
    from base
    qualify row_number() over (
        partition by species_dim_key
        order by canonical_species nulls last, species nulls last, scientific_name nulls last
    ) = 1
)

select
    d.species_dim_key,
    d.taxon_key,
    d.species_key,
    d.accepted_taxon_key,
    d.kingdom,
    d.phylum,
    d.class_name,
    d.order_name,
    d.family,
    d.genus,
    d.species,
    coalesce(i.accepted_species, d.canonical_species) as canonical_species,
    d.is_synonym_or_infraspecific or coalesce(i.taxonomic_status = 'synonym', false) as is_synonym_or_infraspecific,
    d.scientific_name,
    d.taxon_rank,
    i.iucn_taxon_id,
    coalesce(i.iucn_code, 'NE') as iucn_code,
    coalesce(i.iucn_category, 'Not Evaluated') as iucn_category,
    coalesce(i.is_threatened, false) as is_threatened
from deduped d
left join {{ ref('stg_silver_iucn') }} i
    on coalesce(d.canonical_species, d.species) = i.lookup_species
