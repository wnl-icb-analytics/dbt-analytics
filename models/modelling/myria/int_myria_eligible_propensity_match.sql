{{
    config(
        materialized='table',
        tags=['myria_eval'])
}}
/*JUNE 30th UPDATE FIND ALL PATIENTS ELIGIBLE FOR EVALUATION USING USING THE DATES THAT MATCH THE RFL SUBMISSIONS. THIS FILE WILL AUTOMATICALLY UPDATE WHEN NEW SUBMISSIONS 
TO RFL ARE ADDED AND THE LATEST ENROLLMENT FILE IS ADDED from DOCCLA
4th August 2026 - onboarded days calculation changed to use discharged date if available not current date.
12th December 2026 - added prior year activity, and demographics at point of eligibility
*/
with submission_dates as (
select distinct file_date
from {{ ref('stg_myria_rfl_submission_patients') }}
where file_date <= '2026-07-14' 
-- enrolment was paused after this date, so subsequent files should not be treated as waves
-- or file_date >= 'resume date once known' -- add this line once enrolment resumes to include new waves of patients
)
-- CREATE TOTAL POOL OF ELIGIBLE PATIENTS ON EACH SUBMISSION DATE, INCLUDING CONTROL GROUP
, total_pool as (
select patient_id, local_authority, most_recent_nel_admission_date, 
nel_ip_admissions_last_24_months, nel_ip_admissions_last_12_months, 
barnet_hospital_flag, barnet_hospital_count, rfl_flag, rfl_count, 
total_high_risk_conditions, alcohol_dependence, atrial_fibrillation, 
bronchiectasis, cerebrovascular_disease, chronic_kidney_disease, 
chronic_liver_disease, copd, coronary_heart_disease, dementia, 
end_stage_renal_failure, frailty_falls, heart_failure, hypertension, 
liver_failure, osteoporosis, parkinsons_disease, peripheral_vascular_disease,
pulmonary_heart_disease, rheumatoid_arthritis, severe_interstitial_lung_disease,
dbt_valid_from, dbt_valid_to, 'submission_patients' as patient_type
from {{ ref('fct_person_myria_high_risk_patients_published_snapshot') }}
--from modelling.dbt_snapshots.fct_person_myria_high_risk_patients_published_snapshot -- use in dev branches
union all 
select patient_id, local_authority, most_recent_nel_admission_date, 
nel_ip_admissions_last_24_months, nel_ip_admissions_last_12_months, 
barnet_hospital_flag, barnet_hospital_count, rfl_flag, rfl_count, 
total_high_risk_conditions, alcohol_dependence, atrial_fibrillation, 
bronchiectasis, cerebrovascular_disease, chronic_kidney_disease, 
chronic_liver_disease, copd, coronary_heart_disease, dementia, 
end_stage_renal_failure, frailty_falls, heart_failure, hypertension, 
liver_failure, osteoporosis, parkinsons_disease, peripheral_vascular_disease,
pulmonary_heart_disease, rheumatoid_arthritis, severe_interstitial_lung_disease,
dbt_valid_from, dbt_valid_to, 'control_group' as patient_type
from {{ ref('fct_person_myria_control_group_published_snapshot') }}
--from modelling.dbt_snapshots.fct_person_myria_control_group_published_snapshot -- use in dev branches
)
-- FIND THE INFORMATION FOR ELIGIBLE PATIENTS ON THE FIRST (SUBMISSION) DATE THEY BECAME ELIGIBLE
,eligible_patients AS ( 
select
    d.file_date as first_file_date,
    s.patient_id,
    {{ hxflake_pseudo_generation('s.patient_id') }} as hex_id,
    s.patient_type,
    s.local_authority,
        date(s.most_recent_nel_admission_date) as most_recent_nel_admission_date,
        datediff('day', s.most_recent_nel_admission_date, d.file_date) days_since_nel_admission,
        s.nel_ip_admissions_last_24_months,
        s.nel_ip_admissions_last_12_months,
        s.barnet_hospital_flag,
        s.barnet_hospital_count,
        s.rfl_flag,
        s.rfl_count,
        s.total_high_risk_conditions,
        s.alcohol_dependence,
        s.atrial_fibrillation,
        s.bronchiectasis,
        s.cerebrovascular_disease,
        s.chronic_kidney_disease,
        s.chronic_liver_disease,
        s.copd,
        s.coronary_heart_disease,
        s.dementia,
        s.end_stage_renal_failure,
        s.frailty_falls,
        s.heart_failure,
        s.hypertension,
        s.liver_failure,
        s.osteoporosis,
        s.parkinsons_disease,
        s.peripheral_vascular_disease,
        s.pulmonary_heart_disease,
        s.rheumatoid_arthritis,
        s.severe_interstitial_lung_disease
from submission_dates d
join total_pool s
--Return rows that were active immediately before the start of the day after each FILE_DATE
    on s.dbt_valid_from < dateadd(day, 1, d.file_date)
   and (
        s.dbt_valid_to >= dateadd(day, 1, d.file_date)
        or s.dbt_valid_to is null
       )
--select earliest appearance of person in the snapshots
qualify row_number() over(partition by patient_id order by file_date) = 1
)
, patient_lookback_window as (
    select p.patient_id,
        p.first_file_date,
        date(dateadd(day, f.value::int, p.first_file_date)) as x_date
    from eligible_patients as p, lateral flatten(input => array_generate_range(-365, 0)) as f
)
, sus_apc as(
    select 
        apc.sk_patient_id as patient_id,
        sum(case when apc.admission_method_group = 'Non-elective - emergency' and dt.x_date = apc.start_date then 1 else 0 end) as y0_nel_admissions,
        sum(case when apc.admission_method_group = 'Non-elective - emergency' and dt.x_date > apc.start_date then 1 else 0 end) as y0_nel_beddays,
        round(sum(case when apc.admission_method_group = 'Non-elective - emergency' 
            then apc.cost / (1 + datediff(day, apc.start_date, coalesce(apc.end_date, dt.first_file_date))) else 0 end), 2) as y0_nel_cost,
        sum(case when apc.admission_method_group = 'Elective' and dt.x_date = apc.start_date then 1 else 0 end) as y0_el_admissions
    from {{ ref('int_sus_apc_encounter') }} as apc
    inner join patient_lookback_window as dt 
        on apc.sk_patient_id = dt.patient_id
        and dt.x_date between apc.start_date and coalesce(apc.end_date, dt.first_file_date)
    where not apc.is_specialised_commissioning
        and apc.admission_method_group in ('Non-elective - emergency', 'Elective')
    group by 1
)
, sus_ae as (
    select 
        ae.sk_patient_id as patient_id,
        count(*) as y0_ae_attendances,
        round(sum(ae.cost), 2) as y0_ae_cost
    from {{ ref('int_sus_uec_encounter') }} as ae
    inner join eligible_patients as p 
        on ae.sk_patient_id = p.patient_id
        and ae.start_date >= dateadd(day, -365, p.first_file_date)
        and ae.start_date < p.first_file_date
    group by 1
)
, sus_op as (
    select 
        op.sk_patient_id as patient_id
        , count(*) as y0_op_encounters
    from {{ ref('int_sus_op_encounter') }} as op
    inner join eligible_patients as p 
        on op.sk_patient_id = p.patient_id
        and op.start_date >= dateadd(day, -365, p.first_file_date)
        and op.start_date < p.first_file_date
    group by 1
)

--USING OLIDS match HISTORICAL DEMOGRAPHICS RATHER THAN CURRENT 
, demographic_information as (
        select
        e.*,
        --check against PDS as well.
        case when pds.sk_patient_id is not null then 1 else 0 end as on_pds_demog,
        case when pds.sk_patient_id is not null and p.sk_patient_id is not null then 1 else 0 end as is_match_olids,
        case when p.is_active then 1 else 0 end as is_active ,
        p.inactive_reason,
        case when p.is_deceased then 1 else 0 end as is_deceased,
        p.death_date_approx as death_date,
        p.gender, -- expected: 'male', 'female' or 'unknown'
        --Calculating age by: Taking the year difference, Subtracting 1 if the birthday hasn’t occurred yet this year- expected: 0-100 or null 
        datediff(year, p.birth_date_approx, first_file_date) -
        case 
        when date_part(dayofyear, p.birth_date_approx) > date_part(dayofyear, first_file_date) then 1 else 0 end as age_years,
       -- p.age as age_years, --compare
        p.imd_decile_25 as imd_decile,
        case when ch.person_id is not null then 1 else 0 end as is_care_home,
        p.ethnicity_category as ethnicity_group 
    from eligible_patients e
    left join {{ ref('dim_person_demographics_basic') }} pds 
        on e.patient_id = pds.sk_patient_id
    left join {{ ref('dim_person_demographics_historical') }} p 
        on e.patient_id = p.sk_patient_id
        and p.effective_start_date < date(e.first_file_date)
        and (p.effective_end_date >= date(e.first_file_date) or p.effective_end_date is null)
    left join {{ ref('dim_person_care_home') }} ch
        on e.patient_id = ch.sk_patient_id
        and ch.latest_residence_date < date(e.first_file_date)
    --include all historical OLIDS records as latest period_sequence - ie latest but if there is no match to OLIDS then keep in but flag
    qualify p.sk_patient_id is null or row_number() over (partition by p.sk_patient_id order by period_sequence desc) = 1  
   )
--All patients output - includes patients that did not match OLIDS data (is_match_olids = 0). This is because of the IS_ConFIDENTIAL flag in EMIS.
select 
    -- Eligibility fields
    --need patient id for matching to UEC and APC Encounter tables 
    d.patient_id,
    d.hex_id,
    d.on_pds_demog,
    d.is_match_olids,
    d.is_active,
    d.inactive_reason,
    d.death_date,
    d.first_file_date,
    d.patient_type,
    d.local_authority,
    -- Myria status fields
    case when m.enrolled_date is not null then 1 else 0 end as enrolled,
    enrolled_date,
    case when m.onboarded_date is not null then 1 else 0 end as onboarded,
    onboarded_date,
    --datediff('day', onboarded_date, current_date) as days_onboarded, -- Jess changes 3rd August 26.
    case when discharged_date is not null and onboarded_date is not null
    then datediff('day', onboarded_date, discharged_date)
    else datediff('day', onboarded_date, current_date) end as days_onboarded,
    case when m.discharged_date is not null then 1 else 0 end as discharged,
    discharged_date,
    -- Demographic fields
    d.gender,
    d.age_years,
    d.imd_decile,
    d.is_care_home,
    d.ethnicity_group,
    -- High risk conditions fields
    d.most_recent_nel_admission_date,
    d.days_since_nel_admission,
    d.nel_ip_admissions_last_24_months as nel_admissions_2_years,
    -- Prior year activity
    coalesce(apc.y0_nel_admissions, 0) as y0_nel_admissions,
    coalesce(apc.y0_nel_beddays, 0) as y0_nel_beddays,
    coalesce(apc.y0_nel_cost, 0) as y0_nel_cost,
    coalesce(apc.y0_el_admissions, 0) as y0_el_admissions,
    coalesce(ae.y0_ae_attendances, 0) as y0_ae_attendances,
    coalesce(ae.y0_ae_cost, 0) as y0_ae_cost,
    coalesce(op.y0_op_encounters, 0) as y0_op_encounters,
   -- d.nel_ip_admissions_last_12_months,
    d.barnet_hospital_count,
    d.rfl_count,
    d.total_high_risk_conditions,
    d.alcohol_dependence,
    d.atrial_fibrillation,
    d.bronchiectasis,
    d.cerebrovascular_disease,
    d.chronic_kidney_disease,
    d.chronic_liver_disease,
    d.copd,
    d.coronary_heart_disease,
    d.dementia,
    d.end_stage_renal_failure,
    d.frailty_falls,
    d.heart_failure,
    d.hypertension,
    d.liver_failure,
    d.osteoporosis,
    d.parkinsons_disease,
    d.peripheral_vascular_disease,
    d.pulmonary_heart_disease,
    d.rheumatoid_arthritis,
    d.severe_interstitial_lung_disease
from demographic_information d
-- Enrolled status from the canonical Myria table, using the latest enrolled snapshot.
-- Filtering to a single file_date keeps one row per patient (the append table holds one
-- row per patient per file) and auto-advances as new Doccla files are loaded.
left join sus_apc as apc on d.patient_id = apc.patient_id
left join sus_ae as ae on d.patient_id = ae.patient_id
left join sus_op as op on d.patient_id = op.patient_id
left join (
    select * from {{ ref('stg_myria_enrolled_patients') }}
    --SELECT * from STAGING.MYRIA.STG_MYRIA_ENROLLED_PATIENTS
    where file_date = (select max(file_date) from {{ ref('stg_myria_enrolled_patients') }})
    --WHERE FILE_DATE = (SELECT MAX(FILE_DATE) from STAGING.MYRIA.STG_MYRIA_ENROLLED_PATIENTS)
) m on d.hex_id = m.hx_id
where d.death_date is null or d.death_date > d.first_file_date

