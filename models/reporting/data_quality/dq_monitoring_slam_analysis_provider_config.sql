{{
    config(
        materialized='view'
    )
}}

-- =====================================================
-- SLAM DQ - Analytical Provider Configuration
--
-- Purpose:
-- Define providers eligible for version-aware SLAM
-- analysis independently of operational monitoring.
--
-- CORE:
--   Inherited from existing operational configuration.
--
-- OUT_OF_SECTOR:
--   Explicitly configured analytical pilot providers.
--
-- This model does not control operational DQ monitoring,
-- submission timeliness, RAG status or alerts.
-- =====================================================

with core_providers as (

    select
        provider_code,
        provider_name,

        'CORE' as provider_scope,

        true as analysis_enabled,
        false as pilot_enabled

    from {{ ref('dq_monitoring_provider_config') }}

    where dataset_group = 'SLAM'
      and provider_scope = 'CORE'
      and monitor_individually = true

),

out_of_sector_pilot as (

    select
        column1 as provider_code,
        column2 as provider_name,
        column3 as provider_scope,
        column4 as analysis_enabled,
        column5 as pilot_enabled

    from values
        ('RJ7', 'RJ7', 'OUT_OF_SECTOR', true, true),
        ('RJ1', 'RJ1', 'OUT_OF_SECTOR', true, true),
        ('R1H', 'R1H', 'OUT_OF_SECTOR', true, true),
        ('RWG', 'RWG', 'OUT_OF_SECTOR', true, true),
        ('K4F', 'K4F', 'OUT_OF_SECTOR', true, true)

)

select
    provider_code,
    provider_name,
    provider_scope,
    analysis_enabled,
    pilot_enabled

from core_providers

union all

select
    provider_code,
    provider_name,
    provider_scope,
    analysis_enabled,
    pilot_enabled

from out_of_sector_pilot
