{% set bucket = env_var('WAREHOUSE_BUCKET', 'warehouse') %}

with source_data as (
    {% if var('use_iceberg', true) %}
    select *
    from iceberg_scan('s3://{{ bucket }}/silver/iucn_redlist', allow_moved_paths => true)
    {% else %}
    select *
    from {{ ref('seed_silver_iucn') }}
    {% endif %}
)

select
    cast(lookup_species as varchar) as lookup_species,
    cast(accepted_species as varchar) as accepted_species,
    cast(taxonomic_status as varchar) as taxonomic_status,
    cast(iucn_taxon_id as varchar) as iucn_taxon_id,
    cast(iucn_code as varchar) as iucn_code,
    cast(iucn_category as varchar) as iucn_category,
    cast(is_threatened as boolean) as is_threatened,
    cast(_ingested_at as timestamp) as ingested_at
from source_data
