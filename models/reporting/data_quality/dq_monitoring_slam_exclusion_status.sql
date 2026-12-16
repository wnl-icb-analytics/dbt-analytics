{{
    config(
        materialized='view'
    )
}}

-- =====================================================
-- SLAM DQ - Active Exclusion Status
--
-- Provides analyst-facing visibility of exclusions
-- affecting the currently selected registered submission.
-- =====================================================

with registered_submissions as (

    select
        provider_code,
        dataset,
        financial_year,
        fy_month_submitted,
        meta_file_id

    from {{
        ref('int_ls_contract_dataset_submissions')
    }}

),

registry_files as (

    select
        file_id,
        batch_id,
        dv_provider_code,
        feed

    from {{
        ref('stg_sdl_meta_file_registry')
    }}

),

active_exclusions as (

    select
        *

    from {{
        ref('dq_monitoring_slam_submission_exclusions')
    }}

    where exclusion_active = true

)

select
    e.table_id,
    e.provider_code,
    e.file_id,
    e.batch_id,

    r.financial_year,
    r.fy_month_submitted,

    e.exclusion_reason,
    e.recorded_date,
    e.review_status,

    true as currently_excluded

from active_exclusions e

inner join registered_submissions r
    on e.provider_code = r.provider_code
   and e.file_id = r.meta_file_id
   and e.table_id = 'SLAM_' || r.dataset

inner join registry_files f
    on e.file_id = f.file_id
   and e.batch_id = f.batch_id
   and e.provider_code = f.dv_provider_code
   and r.dataset = f.feed