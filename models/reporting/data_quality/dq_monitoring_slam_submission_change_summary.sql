{{
    config(
        materialized='view'
    )
}}

-- =====================================================
-- SLAM DQ - Submission Change Summary
--
-- Purpose:
-- Provide the latest available reporting-cycle position
-- for each provider, activity month and recipient stream.
--
-- Initial scope:
-- LSACM / configured WNL core providers.
--
-- Source:
-- dq_monitoring_slam_submission_cycle_awareness
--
-- Grain:
-- Provider + feed + financial year + activity month
-- + submitting provider + recipient + site.
--
-- The model preserves historical recipient streams.
-- It does not automatically merge commissioning codes.
--
-- This is an analytical summary, not a DQ RAG model.
-- =====================================================


with latest_stream_positions as (

    select
        *

    from {{
        ref('dq_monitoring_slam_submission_cycle_awareness')
    }}

    where is_latest_cycle = true

),


summary as (

    select
        *,

        -- ---------------------------------------------
        -- Stream currency
        -- ---------------------------------------------

        case
            when current_submission_year is null
              or current_submission_month is null
                then 'UNKNOWN'

            when is_current_stream_position = true
                then 'CURRENT'

            when cycles_behind > 0
                then 'HISTORICAL'

            when cycles_behind < 0
                then 'AHEAD_OF_REGISTRY'

            else 'UNKNOWN'

        end as stream_position,

        -- ---------------------------------------------
        -- Did the latest selected reporting cycle
        -- change any monitored measure?
        -- ---------------------------------------------

        case
            when cycle_sequence = 1
                then false

            when has_cycle_changed = true
                then true

            else false

        end as has_latest_cycle_change,

        -- ---------------------------------------------
        -- Does the latest position differ from the
        -- first selected reporting-cycle baseline?
        --
        -- NULL-to-value transitions count as changes.
        -- ---------------------------------------------

        case
            when row_count
                    is distinct from original_row_count
              or actual_activity
                    is distinct from original_actual_activity
              or actual_value
                    is distinct from original_actual_value
              or planned_activity
                    is distinct from original_planned_activity
              or planned_value
                    is distinct from original_planned_value
                then true

            else false

        end as has_net_restatement

    from latest_stream_positions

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

    -- Latest selected submission
    submission_financial_year,
    submission_financial_month,
    submission_version,

    file_id,
    batch_id,
    submission_loaded_at,

    -- Previous reporting cycle
    previous_cycle_month,
    previous_cycle_version,
    previous_cycle_file_id,
    original_cycle_month,
    original_cycle_version,
    
    -- Current measures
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

    -- Original selected-cycle measures
    original_row_count,
    original_actual_activity,
    original_actual_value,
    original_planned_activity,
    original_planned_value,

    -- Latest reporting-cycle movement
    row_change_cycle,
    actual_activity_change_cycle,
    actual_value_change_cycle,
    planned_activity_change_cycle,
    planned_value_change_cycle,

    actual_activity_change_cycle_pct,
    actual_value_change_cycle_pct,
    planned_activity_change_cycle_pct,
    planned_value_change_cycle_pct,

    -- Net original-to-current restatement
    row_change_original,
    actual_activity_change_original,
    actual_value_change_original,
    planned_activity_change_original,
    planned_value_change_original,

    actual_activity_change_original_pct,
    actual_value_change_original_pct,

    -- Reporting-cycle currency
    current_submission_year,
    current_submission_month,
    cycles_behind,

    is_current_reporting_cycle,
    is_current_stream_position,
    stream_position,

    -- Analyst change indicators
    has_latest_cycle_change,
    has_net_restatement

from summary
