{{
    config(
        materialized='view'
    )
}}

-- =====================================================
-- SLAM DQ - Submission Cycle Variance
--
-- Purpose:
--   Compare the final selected representation of each
--   activity month between successive YTD submission
--   reporting cycles.
--
-- Initial scope:
--   LSACM
--   Configured WNL core providers
--
-- Source:
--   dq_monitoring_slam_submission_month_metrics
--
-- Comparison grain:
--   Provider
--   + Feed
--   + Financial year
--   + Activity month
--   + Provider/recipient/site stream
--
-- Example:
--   M02 as reported in M06 V1
--   versus
--   M02 as reported in M07 V2
--
-- Version precedence:
--   Latest platform load timestamp within each
--   submission reporting cycle and stream.
--
-- File/batch IDs are deterministic tie-breakers.
--
-- Missing intermediate cycles are not treated as
-- zero-valued submissions.
--
-- This model does not modify daily DQ history.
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

    -- =================================================
    -- Rank physical versions within the same
    -- submission reporting month.
    --
    -- Example:
    --   M07 V1
    --   M07 V2
    --
    -- M07 V2 wins when loaded later.
    -- =================================================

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


cycle_winners as (

    -- =================================================
    -- Retain one selected physical version per
    -- submission cycle and activity month.
    -- =================================================

    select
        *

    from ranked_versions

    where version_rank = 1

),


cycle_sequence as (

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
                submission_financial_year,
                submission_financial_month

        ) as cycle_sequence,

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

        ) as latest_cycle_rank

    from cycle_winners

),


comparison_values as (

    select
        *,

        -- =================================================
        -- Previous reporting cycle identity
        -- =================================================

        lag(submission_financial_month) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as previous_cycle_month,

        lag(submission_version) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as previous_cycle_version,

        lag(file_id) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as previous_cycle_file_id,

        -- =================================================
        -- Previous reporting cycle measures
        -- =================================================

        lag(row_count) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as previous_row_count,

        lag(actual_activity) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as previous_actual_activity,

        lag(actual_value) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as previous_actual_value,

        lag(planned_activity) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as previous_planned_activity,

        lag(planned_value) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as previous_planned_value,

        -- =================================================
        -- Original selected reporting-cycle identity
        -- =================================================

        first_value(submission_financial_month) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as original_cycle_month,

        first_value(submission_version) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as original_cycle_version,

        -- =================================================
        -- Original selected reporting-cycle measures
        -- =================================================

        first_value(row_count) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as original_row_count,

        first_value(actual_activity) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as original_actual_activity,

        first_value(actual_value) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as original_actual_value,

        first_value(planned_activity) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as original_planned_activity,

        first_value(planned_value) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by cycle_sequence
        ) as original_planned_value

    from cycle_sequence

),


variance as (

    select
        *,

        -- =================================================
        -- Reporting-cycle movement
        -- =================================================

        row_count - previous_row_count
            as row_change_cycle,

        actual_activity - previous_actual_activity
            as actual_activity_change_cycle,

        actual_value - previous_actual_value
            as actual_value_change_cycle,

        planned_activity - previous_planned_activity
            as planned_activity_change_cycle,

        planned_value - previous_planned_value
            as planned_value_change_cycle,

        -- =================================================
        -- Net movement since original selected cycle
        -- =================================================

        row_count - original_row_count
            as row_change_original,

        actual_activity - original_actual_activity
            as actual_activity_change_original,

        actual_value - original_actual_value
            as actual_value_change_original,

        planned_activity - original_planned_activity
            as planned_activity_change_original,

        planned_value - original_planned_value
            as planned_value_change_original,

        -- =================================================
        -- Percentage movement
        -- =================================================

        round(
            100.0 * (actual_activity - previous_actual_activity)
            / nullif(previous_actual_activity, 0),
            2
        ) as actual_activity_change_cycle_pct,

        round(
            100.0 * (actual_value - previous_actual_value)
            / nullif(previous_actual_value, 0),
            2
        ) as actual_value_change_cycle_pct,

        round(
            100.0 * (planned_activity - previous_planned_activity)
            / nullif(previous_planned_activity, 0),
            2
        ) as planned_activity_change_cycle_pct,

        round(
            100.0 * (planned_value - previous_planned_value)
            / nullif(previous_planned_value, 0),
            2
        ) as planned_value_change_cycle_pct,

        round(
            100.0 * (actual_activity - original_actual_activity)
            / nullif(original_actual_activity, 0),
            2
        ) as actual_activity_change_original_pct,

        round(
            100.0 * (actual_value - original_actual_value)
            / nullif(original_actual_value, 0),
            2
        ) as actual_value_change_original_pct,

        -- =================================================
        -- Reporting-cycle change flag
        --
        -- Baseline is not a change event.
        -- NULL transitions count as changes.
        -- =================================================

        case
            when cycle_sequence = 1
                then false

            when row_count
                    is distinct from previous_row_count
              or actual_activity
                    is distinct from previous_actual_activity
              or actual_value
                    is distinct from previous_actual_value
              or planned_activity
                    is distinct from previous_planned_activity
              or planned_value
                    is distinct from previous_planned_value
                then true

            else false
        end as has_cycle_changed

    from comparison_values

)


select
    -- Identity
    table_id,
    provider_code,
    provider_name,
    submitting_organisation_name,

    financial_year,
    activity_financial_month,

    meta_provider_code,
    meta_recipient_code,
    file_site_code,

    -- Selected submission cycle
    submission_financial_year,
    submission_financial_month,
    submission_version,

    file_id,
    batch_id,

    submission_loaded_at,
    submission_sent_at,

    -- Chronology
    cycle_sequence,

    cycle_sequence = 1
        as is_original_cycle,

    latest_cycle_rank = 1
        as is_latest_cycle,

    previous_cycle_month,
    previous_cycle_version,
    previous_cycle_file_id,
    original_cycle_month,
    original_cycle_version,
    
    -- Current selected measures
    row_count,
    actual_activity,
    actual_value,
    planned_activity,
    planned_value,

    -- Previous cycle measures
    previous_row_count,
    previous_actual_activity,
    previous_actual_value,
    previous_planned_activity,
    previous_planned_value,

    -- Original cycle measures
    original_row_count,
    original_actual_activity,
    original_actual_value,
    original_planned_activity,
    original_planned_value,

    -- Absolute cycle movement
    row_change_cycle,
    actual_activity_change_cycle,
    actual_value_change_cycle,
    planned_activity_change_cycle,
    planned_value_change_cycle,

    -- Net original movement
    row_change_original,
    actual_activity_change_original,
    actual_value_change_original,
    planned_activity_change_original,
    planned_value_change_original,

    -- Percentage movement
    actual_activity_change_cycle_pct,
    actual_value_change_cycle_pct,
    planned_activity_change_cycle_pct,
    planned_value_change_cycle_pct,
    actual_activity_change_original_pct,
    actual_value_change_original_pct,

    -- Change indicator
    has_cycle_changed

from variance
