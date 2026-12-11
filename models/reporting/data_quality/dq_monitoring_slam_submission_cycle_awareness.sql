{{
    config(
        materialized='view'
    )
}}

-- =====================================================
-- SLAM DQ - Submission Cycle Awareness
--
-- Purpose:
-- Distinguish latest-within-stream from current
-- provider reporting-cycle position.
--
-- Initial scope:
-- LSACM / configured WNL core providers.
--
-- Source:
-- dq_monitoring_slam_submission_cycle_variance
-- int_ls_contract_dataset_submissions
--
-- Preserve separate recipient streams.
-- No automatic DQ failure for older streams.
-- =====================================================

with current_submission_period as (

    select
        provider_code,

        financial_year as current_submission_year,

        fy_month_submitted as current_submission_month,

        (
            financial_year * 12
            + fy_month_submitted
        ) as current_period_index

    from {{
        ref('int_ls_contract_dataset_submissions')
    }}

    where dataset = 'LSACM'
      and financial_year is not null
      and fy_month_submitted is not null

    qualify row_number() over (
        partition by provider_code

        order by
            financial_year desc,
            fy_month_submitted desc
    ) = 1

),

cycle_data as (

    select
        c.*,

        r.current_submission_year,
        r.current_submission_month,
        r.current_period_index,

        try_to_number(
            left(c.financial_year, 4)
        ) as activity_year_start,

        (
            c.submission_financial_year * 12
            + c.submission_financial_month
        ) as submission_period_index

    from {{
        ref('dq_monitoring_slam_submission_cycle_variance')
    }} c

    left join current_submission_period r
        on c.provider_code = r.provider_code

),

assessed as (

    select
        *,

        case
            when current_period_index is null
                then null

            else
                current_period_index
                - submission_period_index

        end as cycles_behind,

        case
            when current_period_index is null
                then false

            when submission_period_index
                    = current_period_index
                then true

            else false

        end as is_current_reporting_cycle,

        case
            when current_period_index is null
                then false

            when is_latest_cycle = true
             and submission_period_index
                    = current_period_index
                then true

            else false

        end as is_current_stream_position

    from cycle_data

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

    -- Submitted cycle
    submission_financial_year,
    submission_financial_month,
    submission_version,

    file_id,
    batch_id,

    submission_loaded_at,
    submission_sent_at,

    -- Chronology
    cycle_sequence,
    is_original_cycle,
    is_latest_cycle,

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

    -- Original cycle measures
    original_row_count,
    original_actual_activity,
    original_actual_value,
    original_planned_activity,
    original_planned_value,

    -- Cycle movement
    row_change_cycle,
    actual_activity_change_cycle,
    actual_value_change_cycle,
    planned_activity_change_cycle,
    planned_value_change_cycle,

    -- Original-to-current movement
    row_change_original,
    actual_activity_change_original,
    actual_value_change_original,
    planned_activity_change_original,
    planned_value_change_original,

    -- Percentage movements
    actual_activity_change_cycle_pct,
    actual_value_change_cycle_pct,
    planned_activity_change_cycle_pct,
    planned_value_change_cycle_pct,
    actual_activity_change_original_pct,
    actual_value_change_original_pct,

    has_cycle_changed,

    -- Reporting-cycle awareness
    current_submission_year,
    current_submission_month,

    cycles_behind,

    is_current_reporting_cycle,
    is_current_stream_position

from assessed
