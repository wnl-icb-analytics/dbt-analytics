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
-- This configuration supports:
--   1. Version-aware SLAM submission analysis.
--   2. Controlled OOS pilot eligibility in SLAM DQ metrics.
--
-- CORE providers remain governed by operational configuration.
-- OOS monitoring alerts remain disabled in the metrics model.
-- This configuration does not establish submission timeliness
-- or determine whether a submission has been accepted.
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

        -- Existing five-provider pilot
        ('RJ7', 'RJ7', 'OUT_OF_SECTOR', true, true),
        ('RJ1', 'RJ1', 'OUT_OF_SECTOR', true, true),
        ('R1H', 'R1H', 'OUT_OF_SECTOR', true, true),
        ('RWG', 'RWG', 'OUT_OF_SECTOR', true, true),
        ('K4F', 'K4F', 'OUT_OF_SECTOR', true, true),

        -- Second DEV pilot batch: seven NHS trusts
        ('RPY', 'THE ROYAL MARSDEN NHS FOUNDATION TRUST',
         'OUT_OF_SECTOR', true, true),

        ('RQX', 'HOMERTON HEALTHCARE NHS FOUNDATION TRUST',
         'OUT_OF_SECTOR', true, true),

        ('RWH', 'EAST AND NORTH HERTFORDSHIRE TEACHING NHS TRUST',
         'OUT_OF_SECTOR', true, true),

        ('RQW', 'THE PRINCESS ALEXANDRA HOSPITAL NHS TRUST',
         'OUT_OF_SECTOR', true, true),

        ('RTK', 'ASHFORD AND ST PETER''S HOSPITALS NHS FOUNDATION TRUST',
         'OUT_OF_SECTOR', true, true),

        ('RF4', 'BARKING, HAVERING AND REDBRIDGE UNIVERSITY HOSPITALS NHS TRUST',
         'OUT_OF_SECTOR', true, true),

        ('RDU', 'FRIMLEY HEALTH NHS FOUNDATION TRUST',
         'OUT_OF_SECTOR', true, true)

)

, combined_providers as (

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

)

select
    p.provider_code,

    case
        when p.provider_scope = 'OUT_OF_SECTOR'
        then coalesce(
            nullif(org.organisation_name, ''),
            nullif(p.provider_name, ''),
            p.provider_code
        )
        else p.provider_name
    end as provider_name,

    p.provider_scope,
    p.analysis_enabled,
    p.pilot_enabled

from combined_providers p

left join {{ ref('organisation') }} org
    on upper(trim(p.provider_code))
       = org.organisation_code
