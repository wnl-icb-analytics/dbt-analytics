{{ config(enabled=target.name in ['dev', 'snowflake-dev'] and var('enable_optica_snapshot', false)) }}

with staging as (
    select *
    from {{ ref('stg_optica_discharge') }}
),

expected as (
    select count(*) as activity, sum(delay_days) as delay_days
    from staging
    where duplicate_group_size = 1
        and (
            admission_date >= date '2023-10-01'
            or criteria_date >= date '2023-10-01'
            or discharge_date >= date '2023-10-01'
        )
),

actual as (
    select sum(activity) as activity, sum(delay_days) as delay_days
    from {{ ref('fct_system_flow_optica_discharge') }}
)

select 1 as failed_check
from expected
cross join actual
where expected.activity is distinct from coalesce(actual.activity, 0)
    or abs(expected.delay_days - actual.delay_days) > 0.000001
    or (expected.delay_days is null) <> (actual.delay_days is null)

union all

select 1 as failed_check
where (select count(*) from staging)
    <> (select count(*) from {{ source('optica_snapshot', 'raw_optica_discharge') }})
