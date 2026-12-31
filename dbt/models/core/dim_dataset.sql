with base as (
    select distinct
        dataset_key,
        institution_code,
        license,
        basis_of_record
    from {{ ref('stg_silver_occurrence') }}
)

select
    md5(concat_ws(
        '|',
        coalesce(dataset_key, ''),
        coalesce(institution_code, ''),
        coalesce(license, ''),
        coalesce(basis_of_record, '')
    )) as dataset_dim_key,
    dataset_key,
    institution_code,
    license,
    basis_of_record
from base
