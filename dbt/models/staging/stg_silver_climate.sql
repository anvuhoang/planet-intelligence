{% set bucket = env_var('WAREHOUSE_BUCKET', 'warehouse') %}

with source_data as (
    {% if var('use_iceberg', true) %}
    select *
    from iceberg_scan('s3://{{ bucket }}/silver/climate_monthly', allow_moved_paths => true)
    {% else %}
    select *
    from {{ ref('seed_silver_climate') }}
    {% endif %}
)

select
    md5(concat_ws('|', cast(h3_res5 as varchar), cast(year as varchar), cast(month as varchar))) as climate_month_key,
    cast(h3_res5 as varchar) as h3_res5,
    cast(year as integer) as climate_year,
    cast(month as integer) as climate_month,
    cast(avg_temp_c as double) as avg_temp_c,
    cast(min_temp_c as double) as min_temp_c,
    cast(max_temp_c as double) as max_temp_c,
    cast(total_precip_mm as double) as total_precip_mm,
    cast(rainy_days as integer) as rainy_days,
    cast(valid_days as integer) as valid_days,
    cast(_updated_at as timestamp) as updated_at
from source_data
