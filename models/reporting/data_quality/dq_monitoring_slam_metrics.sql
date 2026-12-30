{{ config(
    materialized = 'view'
) }}

-- =====================================================
-- SLAM DQ Monitoring - Current Metrics
--
-- Populations:
--   CORE: Ten configured WNL ICB providers.
--   OOS:  Five controlled out-of-sector pilot providers.
--
-- CORE period selection:
--   Latest eligible registry submission per feed.
--
-- OOS period selection:
--   Latest staged financial period per provider/feed,
--   restricted by the explicitly configured pilot ceiling.
--
-- OOS safeguards:
--   Alerts disabled.
--   Conservative active-exclusion handling.
--   Whole-provider measurements, not WNL-only activity.
--
-- Output grain:
--   Table ID + Provider + Financial Period
-- =====================================================


{% set ceiling_year = var('oos_pilot_fy_start', none) %}
{% set ceiling_month = var('oos_pilot_financial_month', none) %}
{% if ceiling_year is none or ceiling_month is none %}
    {{ exceptions.raise_compiler_error('Set oos_pilot_fy_start and oos_pilot_financial_month via --vars before building OOS pilot metrics') }}
{% endif %}
{% if ceiling_month | int < 1 or ceiling_month | int > 12 %}
    {{ exceptions.raise_compiler_error('oos_pilot_financial_month must be between 1 and 12') }}
{% endif %}

with slam_providers as (
    select provider_code, provider_name, alert_enabled, 'CORE' as provider_scope
    from {{ ref('dq_monitoring_provider_config') }}
    where dataset_group = 'SLAM'
      and provider_scope = 'CORE'
      and monitor_individually = true

    union all

    select o.provider_code,
           coalesce(nullif(o.provider_name, ''), o.provider_code),
           false as alert_enabled,
           'OUT_OF_SECTOR' as provider_scope
    from {{ ref('dq_monitoring_slam_analysis_provider_config') }} o
    where o.provider_scope = 'OUT_OF_SECTOR'
      and o.analysis_enabled = true
      and o.pilot_enabled = true
      and not exists (
          select 1 from {{ ref('dq_monitoring_provider_config') }} c
          where c.dataset_group = 'SLAM' and c.provider_scope = 'CORE'
            and c.monitor_individually = true and c.provider_code = o.provider_code
      )
),
active_exclusions as (
    select table_id, provider_code, file_id, batch_id
    from {{ ref('dq_monitoring_slam_submission_exclusions') }}
    where exclusion_active = true
),
acm_latest_period as (
    select c.provider_code, c.financial_year, c.fy_month_submitted,
           c.meta_file_id, r.batch_id,
           case when e.file_id is not null then true else false end as submission_excluded
    from {{ ref('int_ls_contract_dataset_submissions') }} c
    left join {{ ref('stg_sdl_meta_file_registry') }} r
      on c.meta_file_id = r.file_id
     and c.provider_code = r.dv_provider_code
     and c.dataset = r.feed
    left join active_exclusions e
      on c.provider_code = e.provider_code
     and e.table_id = 'SLAM_LSACM'
     and c.meta_file_id = e.file_id
     and r.batch_id = e.batch_id
    where c.dataset = 'LSACM'
      and c.financial_year is not null
      and c.fy_month_submitted is not null
),
plcm_latest_period as (
    select provider_code, financial_year, fy_month_submitted
    from {{ ref('int_ls_contract_dataset_submissions') }}
    where dataset = 'LSPLCM'
      and financial_year is not null
      and fy_month_submitted is not null
),
-- OOS source-based selection, independently for each feed. Future and
-- unparseable periods are not eligible. Do NOT filter on positive sums:
-- genuine reversals/zero-value periods can be valid.
oos_acm_periods as (
    select a.dv_provider_code as provider_code,
           try_to_number(left(to_varchar(a.dv_financial_year),4)) as fy_start,
           try_to_number(a.dv_financial_month) as financial_month
    from {{ ref('stg_lsacm_latest') }} a
    inner join slam_providers sp
      on sp.provider_code = a.dv_provider_code
     and sp.provider_scope = 'OUT_OF_SECTOR'
    where try_to_number(left(to_varchar(a.dv_financial_year),4)) is not null
      and try_to_number(a.dv_financial_month) between 1 and 12
      and (
          try_to_number(left(to_varchar(a.dv_financial_year),4)) < {{ ceiling_year | int }}
          or (
              try_to_number(left(to_varchar(a.dv_financial_year),4)) = {{ ceiling_year | int }}
              and try_to_number(a.dv_financial_month) <= {{ ceiling_month | int }}
          )
      )
    group by 1,2,3
    qualify row_number() over (
      partition by a.dv_provider_code
      order by fy_start desc, financial_month desc
    ) = 1
),
oos_plcm_periods as (
    select p.dv_provider_code as provider_code,
           try_to_number(left(to_varchar(p.dv_financial_year),4)) as fy_start,
           try_to_number(p.dv_financial_month) as financial_month
    from {{ ref('stg_lsplcm_latest') }} p
    inner join slam_providers sp
      on sp.provider_code = p.dv_provider_code
     and sp.provider_scope = 'OUT_OF_SECTOR'
    where try_to_number(left(to_varchar(p.dv_financial_year),4)) is not null
      and try_to_number(p.dv_financial_month) between 1 and 12
      and (
          try_to_number(left(to_varchar(p.dv_financial_year),4)) < {{ ceiling_year | int }}
          or (
              try_to_number(left(to_varchar(p.dv_financial_year),4)) = {{ ceiling_year | int }}
              and try_to_number(p.dv_financial_month) <= {{ ceiling_month | int }}
          )
      )
    group by 1,2,3
    qualify row_number() over (
      partition by p.dv_provider_code
      order by fy_start desc, financial_month desc
    ) = 1
),
acm_metrics as (
    select current_date() as measurement_date,
           current_timestamp() as measured_at,
           'SLAM_LSACM' as table_id,
           a.dv_provider_code as provider_code,
           sp.provider_name, sp.alert_enabled,
           a.dv_financial_year::integer as financial_year,
           a.dv_financial_month::integer as financial_month,
           count(*) as row_count,
           sum(a.dv_actual_activity) as activity_value,
           sum(a.dv_actual_price) as financial_value,
           count_if(a.dv_actual_activity is null) as null_activity_count,
           count_if(a.dv_actual_price is null) as null_financial_count,
           round(100.0 * count_if(a.dv_actual_activity is null) / nullif(count(*),0),2) as null_activity_pct,
           round(100.0 * count_if(a.dv_actual_price is null) / nullif(count(*),0),2) as null_financial_pct,
           max(a.submission_loaded_at) as latest_submission_loaded_at
    from {{ ref('stg_lsacm_latest') }} a
    inner join slam_providers sp on a.dv_provider_code = sp.provider_code
    left join acm_latest_period lp
      on sp.provider_scope = 'CORE'
     and a.dv_provider_code = lp.provider_code
     and try_to_number(left(to_varchar(a.dv_financial_year),4)) = lp.financial_year
     and a.dv_financial_month = lp.fy_month_submitted
     and lp.submission_excluded = false
    left join oos_acm_periods op
      on sp.provider_scope = 'OUT_OF_SECTOR'
     and a.dv_provider_code = op.provider_code
     and try_to_number(left(to_varchar(a.dv_financial_year),4)) = op.fy_start
     and try_to_number(a.dv_financial_month) = op.financial_month
    where a.dv_provider_code is not null
      and ((sp.provider_scope = 'CORE' and lp.provider_code is not null)
        or (sp.provider_scope = 'OUT_OF_SECTOR' and op.provider_code is not null
            and not exists (
                select 1 from active_exclusions e
                where e.provider_code = a.dv_provider_code
                  and e.table_id = 'SLAM_LSACM'
            )))
    group by a.dv_provider_code, sp.provider_name, sp.alert_enabled,
             a.dv_financial_year, a.dv_financial_month
),
plcm_metrics as (
    select current_date() as measurement_date,
           current_timestamp() as measured_at,
           'SLAM_LSPLCM' as table_id,
           p.dv_provider_code as provider_code,
           sp.provider_name, sp.alert_enabled,
           p.dv_financial_year::integer as financial_year,
           p.dv_financial_month::integer as financial_month,
           count(*) as row_count,
           sum(p.dv_activity_count) as activity_value,
           sum(p.dv_total_cost) as financial_value,
           count_if(p.dv_activity_count is null) as null_activity_count,
           count_if(p.dv_total_cost is null) as null_financial_count,
           round(100.0 * count_if(p.dv_activity_count is null) / nullif(count(*),0),2) as null_activity_pct,
           round(100.0 * count_if(p.dv_total_cost is null) / nullif(count(*),0),2) as null_financial_pct,
           max(p.submission_loaded_at) as latest_submission_loaded_at
    from {{ ref('stg_lsplcm_latest') }} p
    inner join slam_providers sp on p.dv_provider_code = sp.provider_code
    left join plcm_latest_period lp
      on sp.provider_scope = 'CORE'
     and p.dv_provider_code = lp.provider_code
     and try_to_number(left(to_varchar(p.dv_financial_year),4)) = lp.financial_year
     and p.dv_financial_month = lp.fy_month_submitted
    left join oos_plcm_periods op
      on sp.provider_scope = 'OUT_OF_SECTOR'
     and p.dv_provider_code = op.provider_code
     and try_to_number(left(to_varchar(p.dv_financial_year),4)) = op.fy_start
     and try_to_number(p.dv_financial_month) = op.financial_month
    where p.dv_provider_code is not null
      and ((sp.provider_scope = 'CORE' and lp.provider_code is not null)
        or (sp.provider_scope = 'OUT_OF_SECTOR' and op.provider_code is not null
            and not exists (
                select 1 from active_exclusions e
                where e.provider_code = p.dv_provider_code
                  and e.table_id = 'SLAM_LSPLCM'
            )))
    group by p.dv_provider_code, sp.provider_name, sp.alert_enabled,
             p.dv_financial_year, p.dv_financial_month
),
combined as (
    select * from acm_metrics
    union all
    select * from plcm_metrics
)
select measurement_date, measured_at, table_id, provider_code, provider_name,
       alert_enabled, financial_year, financial_month, row_count,
       activity_value, financial_value, null_activity_count,
       null_financial_count, null_activity_pct, null_financial_pct,
       latest_submission_loaded_at
from combined
