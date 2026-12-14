{{
    config(
        materialized='view'
    )
}}

-- =====================================================
-- SLAM DQ - Versioned Submission Month Metrics
--
-- Initial scope:
--   LSACM
--   Configured WNL core providers
--
-- Source:
--   Full STG_LSACM submission history
--   SDL file registry
--
-- Grain:
--   Provider
--   + Feed
--   + Financial year
--   + Submission file/batch
--   + Activity financial month
--
-- This model deliberately retains all submitted
-- versions, including superseded submissions.
--
-- It does NOT select only the latest file.
-- =====================================================


with slam_providers as (

    -- =================================================
    -- Analytical provider eligibility.
    --
    -- Includes configured CORE providers and enabled
    -- OUT_OF_SECTOR pilot providers.
    --
    -- Operational DQ monitoring remains unchanged.
    -- =================================================

    select
        provider_code,
        provider_name

    from {{
        ref('dq_monitoring_slam_analysis_provider_config')
    }}

    where analysis_enabled = true

),



submission_files as (

    select
        feed,
        file_id,
        batch_id,

        file_name,
        original_file_name,

        financial_year as submission_financial_year,
        financial_month as submission_financial_month,

        file_version,

        file_site_code,
        dv_provider_code,

        created_datetime as submission_loaded_at,
        sent_datetime as submission_sent_at,

        row_count as submitted_file_row_count

    from {{ ref('stg_sdl_meta_file_registry') }}

    where feed = 'LSACM'
      and financial_year is not null
      and financial_month between 1 and 12

),

organisation_names as (

    -- =================================================
    -- Governed ODS organisation names.
    --
    -- Resolve the original submitting organisation
    -- rather than the shortened DV_PROVIDER_CODE.
    --
    -- Names are the latest available names, not
    -- necessarily historical names at submission.
    -- =================================================

    select
        organisation_code,
        organisation_name

    from {{ ref('organisation') }}

),


monthly_metrics as (

    select
        'SLAM_LSACM' as table_id,

        a.dv_provider_code as provider_code,
        sp.provider_name,

        a.dv_financial_year as financial_year,
        a.dv_financial_month as activity_financial_month,

        a.meta_file_id,
        a.meta_batch_id,

        a.meta_provider_code,
        a.meta_recipient_code,

        count(*) as row_count,

        sum(a.dv_planned_activity)
            as planned_activity,

        sum(a.dv_actual_activity)
            as actual_activity,

        sum(a.dv_planned_price)
            as planned_value,

        sum(a.dv_actual_price)
            as actual_value,

        count_if(a.dv_planned_activity is null)
            as null_planned_activity_count,

        count_if(a.dv_actual_activity is null)
            as null_actual_activity_count,

        count_if(a.dv_planned_price is null)
            as null_planned_value_count,

        count_if(a.dv_actual_price is null)
            as null_actual_value_count

    from {{ ref('stg_lsacm') }} a

    inner join slam_providers sp
        on a.dv_provider_code = sp.provider_code

    where a.dv_financial_year is not null
      and a.dv_financial_month between 1 and 12

    group by
        a.dv_provider_code,
        sp.provider_name,
        a.dv_financial_year,
        a.dv_financial_month,
        a.meta_file_id,
        a.meta_batch_id,
        a.meta_provider_code,
        a.meta_recipient_code

),


combined as (

    select
        m.table_id,

        m.provider_code,
        m.provider_name,

        m.financial_year,
        m.activity_financial_month,

        r.submission_financial_year,
        r.submission_financial_month,
        r.file_version as submission_version,

        m.meta_file_id as file_id,
        m.meta_batch_id as batch_id,

        r.file_name,
        r.original_file_name,

        m.meta_provider_code,

        coalesce(
            o_original.organisation_name,
            o_cleaned.organisation_name,
            m.meta_provider_code
        ) as submitting_organisation_name,

        m.meta_recipient_code,

        r.file_site_code,

        r.submission_loaded_at,
        r.submission_sent_at,

        r.submitted_file_row_count,

        m.row_count,

        m.planned_activity,
        m.actual_activity,

        m.planned_value,
        m.actual_value,

        m.null_planned_activity_count,
        m.null_actual_activity_count,

        m.null_planned_value_count,
        m.null_actual_value_count

    from monthly_metrics m

    inner join submission_files r
        on m.meta_file_id = r.file_id
       and m.meta_batch_id = r.batch_id
       and m.provider_code = r.dv_provider_code

    left join organisation_names o_original
        on upper(trim(m.meta_provider_code))
            = o_original.organisation_code

    left join organisation_names o_cleaned
        on upper(trim(m.provider_code))
            = o_cleaned.organisation_code
)


select
    *

from combined
