{{ config(
    materialized='view'
) }}

-- =====================================================
-- SLAM DQ Monitoring - Current
--
-- Returns the latest available SLAM DQ status for each
-- configured provider and feed.
--
-- Source:
--   dq_monitoring_slam_status
--
-- Grain:
--   table_id
--   + provider_code
--
-- This model contains no additional DQ logic.
-- It provides a simple current-state layer for
-- downstream reporting and Streamlit.
-- =====================================================


with ranked_status as (

    select
        *,

        row_number() over (
            partition by
                table_id,
                provider_code
            order by
                measurement_date desc,
                measured_at desc
        ) as current_row_number

    from {{ ref('dq_monitoring_slam_status') }}

)


select
    s.measurement_date,
    s.measured_at,

    s.table_id,
    s.provider_code,

    coalesce(
        nullif(cfg.provider_name, ''),
        s.provider_name
    ) as provider_name,

    s.alert_enabled,

    s.financial_year,
    s.financial_month,

    s.previous_measurement_date,
    s.previous_financial_year,
    s.previous_financial_month,
    s.reporting_period_changed,
    s.has_changed,

    s.row_count,
    s.previous_row_count,
    s.row_count_change,
    s.row_count_change_pct,

    s.activity_value,
    s.previous_activity_value,
    s.activity_change,
    s.activity_change_pct,

    s.financial_value,
    s.previous_financial_value,
    s.financial_change,
    s.financial_change_pct,

    s.null_activity_count,
    s.null_activity_pct,
    s.previous_null_activity_pct,
    s.null_activity_pct_change,

    s.null_financial_count,
    s.null_financial_pct,
    s.previous_null_financial_pct,
    s.null_financial_pct_change,

    s.latest_submission_loaded_at,

    s.activity_completeness_status,
    s.financial_completeness_status,

    s.dq_status,
    s.status_reason

from ranked_status s

left join {{ ref('dq_monitoring_slam_analysis_provider_config') }} cfg
    on s.provider_code = cfg.provider_code

where s.current_row_number = 1
