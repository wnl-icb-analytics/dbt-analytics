{{
    config(
        materialized='view'
    )
}}

-- =====================================================
-- SLAM DQ - Submission Trends
--
-- Purpose:
-- Provide submission-cycle observations for meaningful
-- historical trends without repeated daily snapshots.
--
-- Initial scope:
-- LSACM / configured WNL core providers.
--
-- Grain:
-- Provider + feed + activity FY/month
-- + submission FY/month + recipient/site stream.
--
-- Final processed version selected per reporting cycle.
-- Earlier physical versions remain available in the
-- underlying submission-month metrics model.
--
-- Future activity months are excluded.
-- =====================================================

with eligible_submissions as (

    select
        *

    from {{
        ref('dq_monitoring_slam_submission_month_metrics')
    }}

    where submission_financial_month
            >= activity_financial_month

      and submission_financial_year
            = try_to_number(left(financial_year, 4))

      and submission_loaded_at is not null

),

ranked_versions as (

    select
        *,

        row_number() over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code,
                submission_financial_year,
                submission_financial_month

            order by
                submission_loaded_at desc,
                file_id desc,
                batch_id desc
        ) as version_rank

    from eligible_submissions

),

selected_cycles as (

    select
        *

    from ranked_versions

    where version_rank = 1

),

assessed as (

    select
        *,

        row_number() over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code

            order by
                submission_financial_year desc,
                submission_financial_month desc
        ) as latest_activity_month_rank

    from selected_cycles

)

select
    table_id,
    provider_code,
    provider_name,
    submitting_organisation_name,

    financial_year,
    activity_financial_month,

    submission_financial_year,
    submission_financial_month,
    submission_version,

    file_id,
    batch_id,
    submission_loaded_at,

    meta_provider_code,
    meta_recipient_code,
    file_site_code,

    row_count,

    planned_activity,
    actual_activity,
    planned_value,
    actual_value,

    latest_activity_month_rank = 1
        as is_latest_representation

from assessed
