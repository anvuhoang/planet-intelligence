select
    gbif_id,
    md5(concat_ws(
        '|',
        coalesce(cast(taxon_key as varchar), ''),
        coalesce(kingdom, ''),
        coalesce(family, ''),
        coalesce(genus, ''),
        coalesce(species, ''),
        coalesce(scientific_name, '')
    )) as species_dim_key,
    md5(concat_ws(
        '|',
        coalesce(country_code, ''),
        coalesce(state_province, ''),
        coalesce(h3_res5, ''),
        coalesce(h3_res7, ''),
        cast(round(decimal_latitude, 2) as varchar),
        cast(round(decimal_longitude, 2) as varchar)
    )) as location_dim_key,
    md5(concat_ws(
        '|',
        coalesce(cast(observed_year as varchar), ''),
        coalesce(cast(observed_month as varchar), ''),
        coalesce(cast(observed_day as varchar), '')
    )) as time_dim_key,
    md5(concat_ws(
        '|',
        coalesce(dataset_key, ''),
        coalesce(institution_code, ''),
        coalesce(license, ''),
        coalesce(basis_of_record, '')
    )) as dataset_dim_key,
    h3_res5,
    h3_res7,
    decimal_latitude,
    decimal_longitude,
    coordinate_uncertainty_m,
    individual_count,
    observed_date,
    observed_year,
    observed_month,
    recorded_by,
    download_key,
    ingested_at
from {{ ref('stg_silver_occurrence') }}
