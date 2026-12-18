-- Gets list of attendances and diagnoses before the start of current month
{{ 
    config(
        materialized='table',
        static_analysis='off',
        tags='daily')
    }}

-- Keep one row per submitted code per visit, even when several SNOMED codes map to one ICD-10 code.
with diagnoses as (
    select distinct source, visit_occurrence_id, diagnosis_code, snomed_code
    from {{ ref('fct_sus_diagnosis') }}
)

SELECT
        ip.VISIT_OCCURRENCE_ID AS primary_id,
        'IP' AS pod_group,
        ip.POD AS pod,
        REPORTING.MAIN_DATA.DETERMINE_FISCAL_YEAR(TO_DATE(ip.END_DATE)) AS FIN_YEAR,
        MOD(MONTH(ip.END_DATE) + 8, 12) + 1 AS fin_month,
        ip.SK_PATIENT_ID AS patient_id,
        ip.local_patient_identifier,
        ip.REG_PRACTICE_AT_EVENT AS gp_code,
        ip.ORGANISATION_ID AS provider_code,
        ip.ORGANISATION_NAME AS provider_name,
        ip.SITE_ID AS provider_site_code,
        ip.SITE_NAME AS provider_site_name,
        ip.START_DATE AS activity_start_date,
        ip.END_DATE AS activity_date,            
        NULL AS diag_n,
        dx.diagnosis_code AS diag_code,
        ip.gender_at_event,
        ip.ethnicity_at_event,
        ip.age_at_event,
        ip.reg_practice_at_event
    FROM
       {{ ref("int_sus_apc_encounter") }} ip
    LEFT JOIN diagnoses dx
        ON ip.VISIT_OCCURRENCE_ID = dx.VISIT_OCCURRENCE_ID AND dx.source = 'SUS_APC'
     WHERE 
        ip.END_DATE < DATE_TRUNC('month',CURRENT_DATE) -- only activity before the start of this month

UNION ALL

SELECT
        op.VISIT_OCCURRENCE_ID AS primary_id,
        'OP' AS pod_group,
        op.POD AS pod,
        REPORTING.MAIN_DATA.DETERMINE_FISCAL_YEAR(TO_DATE(op.START_DATE)) AS FIN_YEAR,
        MOD(MONTH(op.START_DATE) + 8, 12) + 1 AS fin_month,
        op.SK_PATIENT_ID AS patient_id,
        op.local_patient_identifier,
        op.REG_PRACTICE_AT_EVENT AS gp_code,
        op.ORGANISATION_ID AS provider_code,
        op.ORGANISATION_NAME AS provider_name,
        op.SITE_ID AS provider_site_code,
        op.SITE_NAME AS provider_site_name,
        op.START_DATE AS activity_start_date,    
        op.START_DATE AS activity_date,         
        NULL AS diag_n,
        dx.diagnosis_code AS diag_code,
        op.gender_at_event,
        op.ethnicity_at_event,
        op.age_at_event,
        op.reg_practice_at_event
    FROM 
       {{ ref("int_sus_op_encounter") }} op
    LEFT JOIN diagnoses dx
        ON op.VISIT_OCCURRENCE_ID = dx.VISIT_OCCURRENCE_ID AND dx.source = 'SUS_OP'
     WHERE
        op.START_DATE < DATE_TRUNC('month',CURRENT_DATE) -- only activity before the start of this month
        
    
UNION ALL

SELECT
        ae.VISIT_OCCURRENCE_ID AS primary_id,
        'AE' AS pod_group,
        ae.POD AS pod,
        REPORTING.MAIN_DATA.DETERMINE_FISCAL_YEAR(ae.START_DATE) AS FIN_YEAR,
        MOD(MONTH(ae.START_DATE) + 8, 12) + 1 AS fin_month,
        ae.SK_PATIENT_ID AS patient_id,
        ae.local_patient_identifier,
        ae.REG_PRACTICE_AT_EVENT AS gp_code,
        ae.ORGANISATION_ID AS provider_code,
        ae.ORGANISATION_NAME AS provider_name,
        ae.SITE_ID AS provider_site_code,
        ae.SITE_NAME AS provider_site_name,
        ae.START_DATE AS activity_start_date,   
        ae.START_DATE AS activity_date,           
        NULL AS diag_n,
        dx.diagnosis_code AS diag_code,
        ae.gender_at_event,
        ae.ethnicity_at_event,
        ae.age_at_event,
        ae.reg_practice_at_event
    FROM 
       {{ ref("int_sus_uec_encounter") }} ae
    LEFT JOIN diagnoses dx
        ON ae.VISIT_OCCURRENCE_ID = dx.VISIT_OCCURRENCE_ID AND dx.source = 'SUS_ECDS'
     WHERE
        ae.START_DATE < DATE_TRUNC('month',CURRENT_DATE) -- only activity before the start of this month
