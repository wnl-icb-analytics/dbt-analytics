{{
    config(
        materialized='view'
    )
}}

-- =====================================================
-- SLAM DQ - Submission Month Variance
--
-- Purpose:
--   Track how previously reported financial months
--   change across successive SLAM submissions.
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
--   + Provider/recipient stream
--   + Submission file/batch
--
-- Comparisons:
--   1. Previous submission
--   2. Original eligible submission
--
-- Important:
--   Future-month placeholders are excluded from
--   actual-restatement comparisons.
--
--   Every eligible physical submission is retained,
--   including V1/V2 corrections and unchanged files.
--
--   No daily snapshot history is modified.
-- =====================================================


with eligible_submissions as (

    -- =================================================
    -- Exclude future-month representations.
    --
    -- Example:
    --   M01 submission containing planned M02 data
    --   must not establish the M02 actual baseline.
    --
    -- Future planned-month analysis can be developed
    -- separately using the foundational metrics model.
    -- =================================================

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


submission_sequence as (

    -- =================================================
    -- Establish chronology independently for each
    -- provider/feed/activity-month/recipient stream.
    --
    -- File and batch identifiers are deterministic
    -- tie-breakers, not the primary ordering fields.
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
                file_site_code

            order by
                submission_loaded_at,
                file_id,
                batch_id

        ) as submission_sequence,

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
                submission_loaded_at desc,
                file_id desc,
                batch_id desc

        ) as latest_sequence_rank

    from eligible_submissions

),


comparison_values as (

    select
        *,

        -- =================================================
        -- Previous submission identity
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
            order by submission_sequence
        ) as previous_submission_month,

        lag(submission_version) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by submission_sequence
        ) as previous_submission_version,

        lag(file_id) over (
            partition by
                table_id,
                provider_code,
                financial_year,
                activity_financial_month,
                meta_provider_code,
                meta_recipient_code,
                file_site_code
            order by submission_sequence
        ) as previous_file_id,

        -- =================================================
        -- Previous submitted measures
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
            order by submission_sequence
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
            order by submission_sequence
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
            order by submission_sequence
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
            order by submission_sequence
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
            order by submission_sequence
        ) as previous_planned_value,

        -- =================================================
        -- Original eligible submission measures
        --
        -- Explicit full window prevents ambiguity
        -- around first-value frame behaviour.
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
            order by submission_sequence
            rows between unbounded preceding
                     and unbounded following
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
            order by submission_sequence
            rows between unbounded preceding
                     and unbounded following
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
            order by submission_sequence
            rows between unbounded preceding
                     and unbounded following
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
            order by submission_sequence
            rows between unbounded preceding
                     and unbounded following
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
            order by submission_sequence
            rows between unbounded preceding
                     and unbounded following
        ) as original_planned_value

    from submission_sequence

),


variance as (

    select
        *,

        -- =================================================
        -- Absolute movement since previous submission
        -- =================================================

        row_count - previous_row_count
            as row_change_previous,

        actual_activity - previous_actual_activity
            as actual_activity_change_previous,

        actual_value - previous_actual_value
            as actual_value_change_previous,

        planned_activity - previous_planned_activity
            as planned_activity_change_previous,

        planned_value - previous_planned_value
            as planned_value_change_previous,

        -- =================================================
        -- Net movement since original submission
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
        -- Percentage movement since previous submission
        -- =================================================

        round(
            100.0 * (row_count - previous_row_count)
            / nullif(previous_row_count, 0),
            2
        ) as row_change_previous_pct,

        round(
            100.0 * (actual_activity - previous_actual_activity)
            / nullif(previous_actual_activity, 0),
            2
        ) as actual_activity_change_previous_pct,

        round(
            100.0 * (actual_value - previous_actual_value)
            / nullif(previous_actual_value, 0),
            2
        ) as actual_value_change_previous_pct,

        round(
            100.0 * (planned_activity - previous_planned_activity)
            / nullif(previous_planned_activity, 0),
            2
        ) as planned_activity_change_previous_pct,

        round(
            100.0 * (planned_value - previous_planned_value)
            / nullif(previous_planned_value, 0),
            2
        ) as planned_value_change_previous_pct,

        -- =================================================
        -- Percentage movement since original submission
        -- =================================================

        round(
            100.0 * (row_count - original_row_count)
            / nullif(original_row_count, 0),
            2
        ) as row_change_original_pct,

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

        round(
            100.0 * (planned_activity - original_planned_activity)
            / nullif(original_planned_activity, 0),
            2
        ) as planned_activity_change_original_pct,

        round(
            100.0 * (planned_value - original_planned_value)
            / nullif(original_planned_value, 0),
            2
        ) as planned_value_change_original_pct,

        -- =================================================
        -- Change flags
        --
        -- The first submission is a baseline, not
        -- a change event.
        --
        -- IS DISTINCT FROM handles NULL transitions.
        -- =================================================

        case
            when submission_sequence = 1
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
        end as has_changed,

        case
            when submission_sequence = 1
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
                then false

            else true
        end as unchanged_from_previous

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

    -- Submission identity
    submission_financial_year,
    submission_financial_month,
    submission_version,

    file_id,
    batch_id,

    file_name,
    original_file_name,

    meta_provider_code,
    meta_recipient_code,
    file_site_code,

    submission_loaded_at,
    submission_sent_at,
    submitted_file_row_count,

    -- Chronology
    submission_sequence,

    submission_sequence = 1
        as is_original_submission,

    latest_sequence_rank = 1
        as is_latest_submission,

    previous_submission_month,
    previous_submission_version,
    previous_file_id,

    -- Current measures
    row_count,
    actual_activity,
    actual_value,
    planned_activity,
    planned_value,

    -- Previous measures
    previous_row_count,
    previous_actual_activity,
    previous_actual_value,
    previous_planned_activity,
    previous_planned_value,

    -- Original measures
    original_row_count,
    original_actual_activity,
    original_actual_value,
    original_planned_activity,
    original_planned_value,

    -- Absolute movement from previous
    row_change_previous,
    actual_activity_change_previous,
    actual_value_change_previous,
    planned_activity_change_previous,
    planned_value_change_previous,

    -- Absolute movement from original
    row_change_original,
    actual_activity_change_original,
    actual_value_change_original,
    planned_activity_change_original,
    planned_value_change_original,

    -- Percentage movement from previous
    row_change_previous_pct,
    actual_activity_change_previous_pct,
    actual_value_change_previous_pct,
    planned_activity_change_previous_pct,
    planned_value_change_previous_pct,

    -- Percentage movement from original
    row_change_original_pct,
    actual_activity_change_original_pct,
    actual_value_change_original_pct,
    planned_activity_change_original_pct,
    planned_value_change_original_pct,

    -- Change indicators
    has_changed,
    unchanged_from_previous

from variance
