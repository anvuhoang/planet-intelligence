{% set bucket = env_var('WAREHOUSE_BUCKET', 'warehouse') %}

with source_data as (
    {% if var('use_iceberg', true) %}
    select
        *,
        array_to_string(recordedby, ', ') as _recorded_by_text
    from iceberg_scan('s3://{{ bucket }}/silver/occurrence', allow_moved_paths => true)
    {% else %}
    select
        *,
        cast(recordedby as varchar) as _recorded_by_text
    from {{ ref('seed_silver_occurrence') }}
    {% endif %}
)

select
    cast(gbifid as varchar) as gbif_id,
    cast(datasetkey as varchar) as dataset_key,
    cast(occurrenceid as varchar) as occurrence_id,
    coalesce(nullif(trim(kingdom), ''), 'Unknown') as kingdom,
    nullif(trim(phylum), '') as phylum,
    nullif(trim("class"), '') as class_name,
    nullif(trim("order"), '') as order_name,
    nullif(trim(family), '') as family,
    nullif(trim(genus), '') as genus,
    nullif(trim(species), '') as species,
    coalesce(nullif(trim(canonical_species), ''), nullif(trim(species), '')) as canonical_species,
    coalesce(cast(is_synonym_or_infraspecific as boolean), false) as is_synonym_or_infraspecific,
    nullif(trim(scientificname), '') as scientific_name,
    try_cast(nullif(trim(cast(taxonkey as varchar)), '') as bigint) as taxon_key,
    try_cast(nullif(trim(cast(specieskey as varchar)), '') as bigint) as species_key,
    nullif(trim(taxonrank), '') as taxon_rank,
    upper(trim(countrycode)) as country_code,
    coalesce(nullif(trim(stateprovince), ''), 'Unknown') as state_province,
    cast(decimallatitude as double) as decimal_latitude,
    cast(decimallongitude as double) as decimal_longitude,
    cast(coordinateuncertaintyinmeters as double) as coordinate_uncertainty_m,
    cast(h3_res5 as varchar) as h3_res5,
    cast(h3_res7 as varchar) as h3_res7,
    cast(year as integer) as observed_year,
    cast(month as integer) as observed_month,
    cast(day as integer) as observed_day,
    cast(observed_date as date) as observed_date,
    coalesce(nullif(trim(basisofrecord), ''), 'UNKNOWN') as basis_of_record,
    coalesce(cast(individualcount as integer), 1) as individual_count,
    coalesce(nullif(trim(license), ''), 'UNKNOWN') as license,
    coalesce(nullif(trim(institutioncode), ''), 'UNKNOWN') as institution_code,
    nullif(trim(_recorded_by_text), '') as recorded_by,
    cast(_download_key as varchar) as download_key,
    cast(_ingested_at as timestamp) as ingested_at
from source_data
