{{
    config(
        materialized='table',
        tags=['myria_eval'])
}}

select
    date_trunc('month', d.date) as date_month,
    d.patient_type,
    d.myria_status,
    d.activity_status,
    count(d.date) as n_patient_days,
    count(d.date) / 365.0 as n_patient_years,
    -- cost
    sum(d.ip_nel_emergency_cost) as ip_nel_emergency_cost,
    sum(d.ip_elective_cost) as ip_elective_cost,
    sum(d.ae_cost) as ae_cost,
    sum(d.op_cost) as op_cost,
    sum(d.gp_cost) as gp_cost,
    -- encounters
    sum(d.ip_nel_emergency_encounters) as ip_nel_emergency_encounters,
    sum(d.ip_elective_encounters) as ip_elective_encounters,
    sum(d.ae_encounters) as ae_encounters,
    sum(d.op_encounters) as op_encounters,
    sum(d.gp_encounters) as gp_encounters,
    -- bed days
    sum(d.ip_nel_emergency_duration) as ip_nel_emergency_duration,
    sum(d.ip_elective_duration) as ip_elective_duration,
    -- deaths
    sum(case when d.date = m.death_date then 1 else 0 end) as death_flag,
    -- encounters banded
    sum (d.ip_nel_emergency_encounters_short) as ip_nel_emergency_encounters_short,
    sum (d.ip_nel_emergency_encounters_medium) as ip_nel_emergency_encounters_medium,
    sum (d.ip_nel_emergency_encounters_long) as ip_nel_emergency_encounters_long
from {{ ref("int_myria_evaluation_daily") }} as d
group by all