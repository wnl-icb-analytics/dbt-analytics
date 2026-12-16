{{
    config(
        materialized='table',
        tags=['myria_eval'])
}}

/*aggregates the patient-level data into annualised cohort-level cost and activity metrics, grouped by:
myria_status = cohort/group (e.g. treatment vs control),activity_status = pre vs post intervention 
So each row = one cohort × pre/post period
*/

with yearly_agg_by_patient as (
    select
        hex_id,
        patient_type,
        myria_status,
        activity_status,
        count(*) as n_days,
        count(*) / 365.0 as n_years,
        -- calculate how much the timeframe within each period must be scale to equate to a year.
        -- Small observed timeframes are capped at 4x annualisation to avoid extreme outliers (e.g. 1 day of activity is scaled to 365 days)
        least(case 
            when count(*) = 0 then null
            else 365.0 / count(*)
            end, 4) as annualisation_factor,
        -- cost
        sum (ip_nel_emergency_cost) as ip_nel_emergency_cost,
        sum (ip_elective_cost) as ip_elective_cost,
        sum (ae_cost) as ae_cost,
        sum (op_cost) as op_cost,
        sum (gp_cost) as gp_cost,
        -- encounters
        sum (ip_nel_emergency_encounters) as ip_nel_emergency_encounters,
        sum (ip_elective_encounters) as ip_elective_encounters,
        sum (ae_encounters) as ae_encounters,
        sum (op_encounters) as op_encounters,
        sum (gp_encounters) as gp_encounters,
        -- bed days
        sum (ip_nel_emergency_duration) as ip_nel_emergency_duration,
        sum (ip_elective_duration) as ip_elective_duration,
        -- deaths
        max(death_flag) as death_flag,
        -- encounters banded
        sum (ip_nel_emergency_encounters_short) as ip_nel_emergency_encounters_short,
        sum (ip_nel_emergency_encounters_medium) as ip_nel_emergency_encounters_medium,
        sum (ip_nel_emergency_encounters_long) as ip_nel_emergency_encounters_long
    from {{ ref("int_myria_evaluation_daily") }} as m
    group by 1, 2, 3, 4
)

select
    patient_type,
    myria_status,
    activity_status,
    count(*) as patients,
    -- IP NON-ELECTIVE EMERGENCY STATS------------------------------------------------
    --ENCOUNTERS
    avg(ip_nel_emergency_encounters * annualisation_factor) as avg_ip_nel_emergency_encounters,
    stddev(ip_nel_emergency_encounters * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_encounters,
    --COST
    avg(ip_nel_emergency_cost * annualisation_factor) as avg_ip_nel_emergency_cost,
    stddev(ip_nel_emergency_cost * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_cost,
    --DURATION
    avg(ip_nel_emergency_duration * annualisation_factor) as avg_ip_nel_emergency_duration,
    stddev(ip_nel_emergency_duration * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_duration,
    -- IP ELECTIVE STATS-----------------------------------------------
    --ENCOUNTERS
    avg(ip_elective_encounters * annualisation_factor) as avg_ip_elective_encounters,
    stddev(ip_elective_encounters * annualisation_factor) / sqrt(count(*)) as se_ip_elective_encounters,
    --COST
    avg(ip_elective_cost * annualisation_factor) as avg_ip_elective_cost,
    stddev(ip_elective_cost * annualisation_factor) / sqrt(count(*)) as se_ip_elective_cost,
    --DURATION
    avg(ip_elective_duration * annualisation_factor) as avg_ip_elective_duration,
    stddev(ip_elective_duration * annualisation_factor) / sqrt(count(*)) as se_ip_elective_duration,
    -- A&E STATS-----------------------------------------------
    --ENCOUNTERS
    avg(ae_encounters * annualisation_factor) as avg_ae_encounters,
    stddev(ae_encounters * annualisation_factor) / sqrt(count(*)) as se_ae_encounters,
    --COST
    avg(ae_cost * annualisation_factor) as avg_ae_cost,
    stddev(ae_cost * annualisation_factor) / sqrt(count(*)) as se_ae_cost,
    -- OUTPATIENT STATS-----------------------------------------------
    --ENCOUNTERS
    avg(op_encounters * annualisation_factor) as avg_op_encounters,
    stddev(op_encounters * annualisation_factor) / sqrt(count(*)) as se_op_encounters,
    --COST
    avg(op_cost * annualisation_factor) as avg_op_cost,
    stddev(op_cost * annualisation_factor) / sqrt(count(*)) as se_op_cost,
    -- GP STATS-----------------------------------------------
    --ENCOUNTERS
    avg(gp_encounters * annualisation_factor) as avg_gp_encounters,
    stddev(gp_encounters * annualisation_factor) / sqrt(count(*)) as se_gp_encounters,
    --COST
    avg(gp_cost * annualisation_factor) as avg_gp_cost,
    stddev(gp_cost * annualisation_factor) / sqrt(count(*)) as se_gp_cost,
    -- MORTALITY STATS-----------------------------------------------
    sum(death_flag) as patient_deaths,
    avg(death_flag) / max(n_years) as annualised_death_rate,
    -- NEL ENCOUNTERS BANDED
    avg(ip_nel_emergency_encounters_short * annualisation_factor) as avg_ip_nel_emergency_encounters_short,
    stddev(ip_nel_emergency_encounters_short * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_encounters_short,
    avg(ip_nel_emergency_encounters_medium * annualisation_factor) as avg_ip_nel_emergency_encounters_medium,
    stddev(ip_nel_emergency_encounters_medium * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_encounters_medium,
    avg(ip_nel_emergency_encounters_long * annualisation_factor) as avg_ip_nel_emergency_encounters_long,
    stddev(ip_nel_emergency_encounters_long * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_encounters_long
from yearly_agg_by_patient as m 
where n_days <> 0
group by 1, 2, 3

union all
select
    patient_type,
    'Total' as myria_status,
    activity_status,
    count(*) as patients,
    -- IP NON-ELECTIVE EMERGENCY STATS------------------------------------------------
    --ENCOUNTERS
    avg(ip_nel_emergency_encounters * annualisation_factor) as avg_ip_nel_emergency_encounters,
    stddev(ip_nel_emergency_encounters * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_encounters,
    --COST
    avg(ip_nel_emergency_cost * annualisation_factor) as avg_ip_nel_emergency_cost,
    stddev(ip_nel_emergency_cost * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_cost,
    --DURATION
    avg(ip_nel_emergency_duration * annualisation_factor) as avg_ip_nel_emergency_duration,
    stddev(ip_nel_emergency_duration * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_duration,
    -- IP ELECTIVE STATS-----------------------------------------------
    --ENCOUNTERS
    avg(ip_elective_encounters * annualisation_factor) as avg_ip_elective_encounters,
    stddev(ip_elective_encounters * annualisation_factor) / sqrt(count(*)) as se_ip_elective_encounters,
    --COST
    avg(ip_elective_cost * annualisation_factor) as avg_ip_elective_cost,
    stddev(ip_elective_cost * annualisation_factor) / sqrt(count(*)) as se_ip_elective_cost,
    --DURATION
    avg(ip_elective_duration * annualisation_factor) as avg_ip_elective_duration,
    stddev(ip_elective_duration * annualisation_factor) / sqrt(count(*)) as se_ip_elective_duration,
    -- A&E STATS-----------------------------------------------
    --ENCOUNTERS
    avg(ae_encounters * annualisation_factor) as avg_ae_encounters,
    stddev(ae_encounters * annualisation_factor) / sqrt(count(*)) as se_ae_encounters,
    --COST
    avg(ae_cost * annualisation_factor) as avg_ae_cost,
    stddev(ae_cost * annualisation_factor) / sqrt(count(*)) as se_ae_cost,
    -- OUTPATIENT STATS-----------------------------------------------
    --ENCOUNTERS
    avg(op_encounters * annualisation_factor) as avg_op_encounters,
    stddev(op_encounters * annualisation_factor) / sqrt(count(*)) as se_op_encounters,
    --COST
    avg(op_cost * annualisation_factor) as avg_op_cost,
    stddev(op_cost * annualisation_factor) / sqrt(count(*)) as se_op_cost,
    -- GP STATS-----------------------------------------------
    --ENCOUNTERS
    avg(gp_encounters * annualisation_factor) as avg_gp_encounters,
    stddev(gp_encounters * annualisation_factor) / sqrt(count(*)) as se_gp_encounters,
    --COST
    avg(gp_cost * annualisation_factor) as avg_gp_cost,
    stddev(gp_cost * annualisation_factor) / sqrt(count(*)) as se_gp_cost,
    -- MORTALITY STATS-----------------------------------------------
    sum(death_flag) as patient_deaths,
    avg(death_flag) / max(n_years) as annualised_death_rate,
    -- NEL ENCOUNTERS BANDED
    avg(ip_nel_emergency_encounters_short * annualisation_factor) as avg_ip_nel_emergency_encounters_short,
    stddev(ip_nel_emergency_encounters_short * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_encounters_short,
    avg(ip_nel_emergency_encounters_medium * annualisation_factor) as avg_ip_nel_emergency_encounters_medium,
    stddev(ip_nel_emergency_encounters_medium * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_encounters_medium,
    avg(ip_nel_emergency_encounters_long * annualisation_factor) as avg_ip_nel_emergency_encounters_long,
    stddev(ip_nel_emergency_encounters_long * annualisation_factor) / sqrt(count(*)) as se_ip_nel_emergency_encounters_long
from yearly_agg_by_patient as m 
where n_days <> 0
group by 1, 2, 3

