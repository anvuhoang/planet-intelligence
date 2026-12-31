with clean_counts as (
    select
        dataset_key,
        institution_code,
        count(*) as clean_records
    from {{ ref('stg_silver_occurrence') }}
    group by 1, 2
),

quarantine_counts as (
    select
        dataset_key,
        institution_code,
        count(*) as quarantined_records,
        count(*) filter (where reject_reason like '%missing_coordinates%') as missing_coordinates_count,
        count(*) filter (where reject_reason like '%outside_vietnam_box%') as outside_vietnam_box_count,
        count(*) filter (where reject_reason like '%outside_vietnam_border%') as outside_vietnam_border_count,
        count(*) filter (where reject_reason like '%country_mismatch%') as country_mismatch_count,
        count(*) filter (where reject_reason like '%invalid_coordinate_flag%') as invalid_coordinate_flag_count,
        count(*) filter (where reject_reason like '%country_or_grid_centroid%') as country_or_grid_centroid_count,
        count(*) filter (where reject_reason like '%high_uncertainty%') as high_uncertainty_count,
        count(*) filter (where reject_reason like '%invalid_year%') as invalid_year_count,
        count(*) filter (where reject_reason like '%duplicate_observation%') as duplicate_observation_count
    from {{ ref('stg_silver_quarantine') }}
    group by 1, 2
),

combined as (
    select
        coalesce(c.dataset_key, q.dataset_key) as dataset_key,
        coalesce(c.institution_code, q.institution_code) as institution_code,
        coalesce(c.clean_records, 0) as clean_records,
        coalesce(q.quarantined_records, 0) as quarantined_records,
        coalesce(q.missing_coordinates_count, 0) as missing_coordinates_count,
        coalesce(q.outside_vietnam_box_count, 0) as outside_vietnam_box_count,
        coalesce(q.outside_vietnam_border_count, 0) as outside_vietnam_border_count,
        coalesce(q.country_mismatch_count, 0) as country_mismatch_count,
        coalesce(q.invalid_coordinate_flag_count, 0) as invalid_coordinate_flag_count,
        coalesce(q.country_or_grid_centroid_count, 0) as country_or_grid_centroid_count,
        coalesce(q.high_uncertainty_count, 0) as high_uncertainty_count,
        coalesce(q.invalid_year_count, 0) as invalid_year_count,
        coalesce(q.duplicate_observation_count, 0) as duplicate_observation_count
    from clean_counts c
    full outer join quarantine_counts q
        on c.dataset_key = q.dataset_key
        and c.institution_code = q.institution_code
)

select
    dataset_key,
    institution_code,
    clean_records + quarantined_records as total_records,
    clean_records,
    quarantined_records,
    round(100.0 * clean_records / nullif(clean_records + quarantined_records, 0), 2) as clean_rate_pct,
    missing_coordinates_count,
    outside_vietnam_box_count,
    outside_vietnam_border_count,
    country_mismatch_count,
    invalid_coordinate_flag_count,
    country_or_grid_centroid_count,
    high_uncertainty_count,
    invalid_year_count,
    duplicate_observation_count
from combined
