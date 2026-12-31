{% set bucket = env_var('WAREHOUSE_BUCKET', 'warehouse') %}

with source_data as (
    {% if var('use_iceberg', true) %}
    select *
    from iceberg_scan('s3://{{ bucket }}/silver/occurrence_quarantine', allow_moved_paths => true)
    {% else %}
    select *
    from {{ ref('seed_silver_quarantine') }}
    {% endif %}
)

select
    cast(gbifid as varchar) as gbif_id,
    cast(datasetkey as varchar) as dataset_key,
    coalesce(nullif(trim(institutioncode), ''), 'UNKNOWN') as institution_code,
    coalesce(nullif(trim(basisofrecord), ''), 'UNKNOWN') as basis_of_record,
    cast(_reject_reason as varchar) as reject_reason,
    cast(_download_key as varchar) as download_key,
    cast(_ingested_at as timestamp) as ingested_at
from source_data
