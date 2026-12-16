{{
    config(
        materialized='view'
    )
}}

-- =====================================================
-- SLAM DQ - Known Submission Exclusions
--
-- Purpose:
-- Register confirmed problematic physical submissions
-- that should not contribute to operational DQ metrics.
--
-- Exclusions are file-specific and auditable.
--
-- This model does not modify source submissions,
-- governed staging or version-aware analytical history.
-- =====================================================

select
    column1::varchar as table_id,
    column2::varchar as provider_code,
    column3::number as file_id,
    column4::number as batch_id,
    column5::varchar as exclusion_reason,
    column6::boolean as exclusion_active,
    column7::date as recorded_date,
    column8::varchar as review_status

from values

    (
        'SLAM_LSACM',
        'RRV',
        2771929,
        1774297,
        'Confirmed UCLH reporting-period coding inconsistency in FY2026/27 M08 submission.',
        true,
        '2026-12-16',
        'AWAITING_CORRECTED_SUBMISSION'
    )