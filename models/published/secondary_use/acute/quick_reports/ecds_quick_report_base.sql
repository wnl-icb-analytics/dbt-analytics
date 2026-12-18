{{
    config(
        materialized='table',
        tags=['quick_reports'])
}}
/* Base table AE Encounters for rolling 12m view from OBT_ENCOUNTER_UEC reporting table.
impute missing demographics from PDS Demographics
*/
--WNL short names and tidied up site_names
with wnl_prov_base as (
select distinct 
u.organisation_id as provider_code, 
u.organisation_name as provider_name, 
u.site_id as site_code, 
CASE 
    WHEN u.site_id = 'R1K12' THEN 'UCC Central Middlesex Hospital'
    WHEN u.site_id = 'RP641' THEN 'Moorfields City Road'
    WHEN u.site_id = 'RP601' THEN 'Richard Desmond Eye Centre'
    WHEN u.site_id = 'RQM25' THEN 'UCC Chelsea & Westminster Hospital'
    WHEN u.site_id = 'J4X8V' THEN 'UCC West Middlesex University Hospital'
    WHEN u.site_id = 'RYX01' THEN 'UCC St Charles Hospital'
    WHEN u.site_id = 'RAS02' THEN 'Mount Vernon Hospital'
    WHEN u.site_id = 'R1K14' THEN 'UCC Ealing Hospital'
    WHEN u.site_id = 'R1K11' THEN 'UCC Northwick Park'
    WHEN u.site_id = 'RYJ01' THEN REGEXP_REPLACE(site_name, ' \\(HQ\\)$', '')
    ELSE u.site_name END AS site_name
FROM {{ ref("obt_encounter_uec") }} u
--FROM  REPORTING.ACUTE.OBT_ENCOUNTER_UEC u
where u.organisation_id in ('RKE', 'RAL', 'R1K','RAS','RQM','RYJ','RYX','RP6','RRV','RAP') OR u.site_id = 'RAPNM'
and u.start_date >= DATEADD(
    'year', -2,
    DATE_FROM_PARTS(YEAR(CURRENT_DATE) - IFF(MONTH(CURRENT_DATE) < 4, 1, 0),4,1 ) )
)
,WNL_NAMES AS (
select
b.provider_code,
CASE
WHEN b.provider_code = 'RAP' THEN 'Royal Free London NHS Foundation Trust'
ELSE b.provider_name END AS provider_name,
CASE 
WHEN b.provider_code = 'RAP' THEN 'RFL' 
WHEN b.provider_code = 'RP6' THEN 'MOOR'
WHEN b.provider_code = 'R1K' THEN 'LNWHT'
WHEN b.provider_code = 'RKE' THEN 'WHIT'
ELSE w.provider_shorthand END AS provider_shorthand,
b.site_code,
b.site_name,
FROM wnl_prov_base b
LEFT JOIN (select distinct provider_code,provider_shorthand from {{ ref('stg_reference_wnl_reporting_names') }} WHERE provider_type <> 'Mental Health') w using (provider_code)
--LEFT JOIN (select distinct provider_code,provider_shorthand from STAGING.REFERENCE.STG_REFERENCE_WNL_REPORTING_NAMES WHERE provider_type <> 'Mental Health') w using (provider_code)
)
--for non wnl activity can find which ICB the patient is registered with
,lookup_icb as (
select sk_organisation_id, 
REPLACE(
    REPLACE(organisation_name, 'NHS ', ''),' Integrated Care Board','') AS icb_name
FROM {{ ref('stg_dictionary_dbo_organisation')}}
--FROM STAGING.DICTIONARY.STG_DICTIONARY_DBO_ORGANISATION
where organisation_name like '%Integrated Care Board'
)
--get accurate residential location.
,borough_res_category as (
    SELECT 
    lsoa21_cd, 
    lsoa21_nm, 
    wd25_cd, 
    wd25_nm, 
    lad25_cd, 
    lad25_nm,
    CASE
        WHEN lad25_cd IN ('E09000003', 'E09000007', 'E09000010', 'E09000014', 'E09000019','E09000005','E09000009','E09000013','E09000015','E09000017','E09000018','E09000020','E09000033') then 'WNL'
        WHEN lad25_cd LIKE 'E09%' THEN 'Other London'
        WHEN lad25_cd IS NULL THEN 'Unknown' 
        ELSE 'Outside London' END AS residential_location
FROM {{ ref('stg_reference_lsoa21_ward25_lad25') }}
--FROM STAGING.REFERENCE.STG_REFERENCE_LSOA21_WARD25_LAD25
)
--get GLA housing led population projections
,gla_ward_proj as (
SELECT
    gss_code AS lad_code,
    area_code AS ward_code,
    ROUND(MAX(CASE WHEN population_year = '2024'
        THEN population_estimate_or_projection_value END)) AS pop_proj_2024,
    ROUND(MAX(CASE WHEN population_year = '2025'
        THEN population_estimate_or_projection_value END)) AS pop_proj_2025,
    ROUND(MAX(CASE WHEN population_year = '2026'
        THEN population_estimate_or_projection_value END)) AS pop_proj_2026
FROM {{ ref('stg_ukhfd_gla_2024_housing_led_pop_proj_total_ward') }}
--FROM STAGING.UKHFD.STG_UKHFD_GLA_2024_HOUSING_LED_POP_PROJ_TOTAL_WARD
WHERE gss_code IN (
    'E09000003', 'E09000007', 'E09000010', 'E09000014',
    'E09000019', 'E09000005', 'E09000009', 'E09000013',
    'E09000015', 'E09000017', 'E09000018', 'E09000020',
    'E09000033'
)
AND sex = 'total'
AND variant = 'central_ward'
AND area_code <> 'total'
AND population_year IN ('2024', '2025','2026')
GROUP BY
    gss_code,
    area_code
)
--weighted populations available for Acute services for 2025/26 only
--weighted populations for Core Services
,weighted_pop AS (
    SELECT
        p.practice_code,
        MAX(CASE WHEN p.financial_year = '2024/25' THEN p.WEIGHTED_PATIENTS_CORE END) AS core_weighted_2425,
        MAX(CASE WHEN p.financial_year = '2025/26' THEN p.WEIGHTED_PATIENTS_CORE END) AS core_weighted_2526,
        MAX(CASE WHEN p.financial_year = '2026/27' THEN p.WEIGHTED_PATIENTS_CORE END) AS core_weighted_2627
    FROM {{ ref('practice_weighted_population') }} p
    --FROM REFERENCE.PRIMARY_CARE.PRACTICE_WEIGHTED_POPULATION p
    WHERE p.financial_year IN ('2024/25', '2025/26', '2026/27')
      AND EXISTS (SELECT 1 
        FROM {{ ref('practice_wnl_all') }} w
        --FROM REFERENCE.PRIMARY_CARE.PRACTICE_WNL_ALL w
        WHERE w.practice_code = p.practice_code
      )
    GROUP BY p.practice_code
)
--build table for last 3 financial years and rolling 12m flag
,base_table as (
SELECT
--COMMISSIONING DETAILS AND PRIMARY CARE
u.sk_patient_id,
u.visit_occurrence_id,
u.commissioner_code_at_event as commissioner_code,
IFF(u.commissioner_code_at_event IN ('07X','07M','08H','08D','07R','07P','07W','07Y','08C','08E','08G','08Y','09A','W2U3Z','93C','93C00','Z9B2Z','QRV','QRV00','QMJ','QMJ00'),'WNL','Other') comm_group,
--PRIMARY CARE substitute PDS registered code where missing or coded as missing in the ECDS.
--substitute PDS registered code where missing,
CASE 
WHEN u.reg_practice_at_event in ('Z11111','V88888','Unknow','X99999','999999','Z10000','Z12345','V99998','V81999','V81997','V81998','Y90001') 
OR NULLIF(TRIM(u.reg_practice_at_event), '') IS NULL THEN UPPER(pds.practice_code)
ELSE UPPER(u.reg_practice_at_event) END as practice_code,
CASE 
WHEN u.reg_practice_at_event in ('Z11111','V88888','Unknow','X99999','999999','Z10000','Z12345','V99998','V81999','V81997','V81998','Y90001') 
 OR NULLIF(TRIM(u.reg_practice_at_event), '') IS NULL THEN UPPER(pds.practice_name)
ELSE reg_practice_name_latest END AS practice_name,
u.reg_practice_pcn_name_latest as pcn_name,
u.reg_practice_health_borough_name_latest as health_borough,
u.reg_practice_neighbourhood_name_latest as practice_neighbourhood,
--PROVIDER
u.organisation_id as provider_code,
COALESCE(u.organisation_name,org2.organisation_name) AS provider_name,
u.site_id as site_code,
REGEXP_REPLACE(u.site_name,'\\bUtc\\b', 'UTC') as site_name,
--DEPARTMENT
CASE 
WHEN u.department_type = '01' THEN 'Major'
WHEN u.department_type = '02' THEN 'Mono'
WHEN u.department_type = '03' THEN 'UTC'
WHEN department_type = '04' THEN 'WIC'
WHEN department_type = '05' THEN 'SDEC'
WHEN department_type = '06' THEN 'UTC Extended Care'
WHEN department_type = '99' THEN 'Unknown'
ELSE department_type END as dept_type_desc,
--ATTENDANCE DATE/TIME
u.start_date as attendance_date,
CASE WHEN u.start_date >= DATEADD('month', -12, CURRENT_DATE) THEN TRUE ELSE FALSE END AS is_last_12m,
u.financial_year,
CASE 
        WHEN MONTH(u.start_date) >= 4 
        THEN YEAR(u.start_date) || '/' || RIGHT(YEAR(u.start_date) + 1, 2)
        ELSE (YEAR(u.start_date) - 1) || '/' || RIGHT(YEAR(u.start_date), 2)
    END as financial_year_label,
CASE 
    WHEN MONTH(u.start_date) >= 4 
        THEN MONTH(u.start_date) - 3
    ELSE MONTH(u.start_date) + 9
END AS financial_month_no,
DATE_TRUNC('month', u.start_date) AS month_start_date,
TO_CHAR(u.start_date, 'mon-yy') AS month_label,
TO_NUMBER(TO_CHAR(u.start_date, 'YYYYMM')) AS month_sort,
DATE_TRUNC('WEEK', u.start_date)::DATE AS week_start_date,
TO_CHAR(DATE_TRUNC('WEEK', u.start_date),'DD-MON-YY') AS week_label,
DECODE(DAYNAME(u.start_date),
    'Mon', 'Monday',
    'Tue', 'Tuesday',
    'Wed', 'Wednesday',
    'Thu', 'Thursday',
    'Fri', 'Friday',
    'Sat', 'Saturday',
    'Sun', 'Sunday'
) AS day_of_week,
DAYOFWEEKISO(u.start_date) AS day_of_week_sort,
u.start_time,
DATE_PART('HOUR', u.start_time) AS hour_of_arrival_sort,
TO_CHAR(u.start_time, 'HH12 AM') AS hour_of_arrival,
--DURATION AND BREACHES
u.duration_minutes as duration,
--duration > 240 mins (4hrs)
u.duration_minutes > 240 is_4_hour_breach,
--duration > 720 mins (12 hrs)
u.duration_minutes >720 is_12_hour_breach,
--duration > 4320 mins (72 hrs)
u.duration_minutes > 4320 is_72_hour_breach,
--ARRIVAL MODE
CASE 
WHEN u.arrival_mode_code in ('1048031000000100','1048041000000109') THEN 'Emergency Ambulance'
WHEN u.arrival_mode_code in ('1048051000000107','1048081000000101') THEN 'Air Ambulance'
WHEN u.arrival_mode_code in ('1048001000000106','1047991000000102') THEN 'Police/Prison Transport'
WHEN u.arrival_mode_code in ('1048071000000103') THEN 'Own Transport'
WHEN u.arrival_mode_code in ('1048061000000105') THEN 'Public Transport'
WHEN u.arrival_mode_code in ('1048021000000102') THEN 'Non Emergency Ambulance'
WHEN u.arrival_mode_code IS NULL THEN 'Unknown'
END AS arrival_mode_short,
u.arrival_mode_code IN ('1048031000000100','1048041000000109', '1048051000000107') AS arrival_by_ambulance,
--CLINICAL GROUPINGS
u.hrg_code,
u.core_hrg_desc,
CASE
WHEN u.chief_complaint_ecds_group1 = 'General' THEN 'General/Non-specific'
WHEN u.chief_complaint_ecds_group1 = 'Circulation / chest' THEN 'Circulation/Chest'
WHEN u.chief_complaint_ecds_group1 = 'Airway / breathing' THEN 'Airway/Breathing'
WHEN u.chief_complaint_ecds_group1 = 'Psychosocial / Behaviour change' THEN 'Psychosocial/Behaviour change'
WHEN u.chief_complaint_ecds_group1 IS NULL THEN 'Unknown'
ELSE u.chief_complaint_ecds_group1 END AS chief_complaint_group,
CASE
WHEN u.primary_diagnosis_desc_ecds_group1 = 'Env / social / comp / NAD' THEN 'Environmental/Social/Complications/No abnormality'
WHEN u.primary_diagnosis_desc_ecds_group1 = 'Trauma / FB' THEN 'Trauma/Foreign Body'
WHEN u.primary_diagnosis_desc_ecds_group1 = 'Psych / tox / D+A' THEN 'Pysch/Toxicology/Drugs/Alcohol'
WHEN u.primary_diagnosis_desc_ecds_group1 = 'Fracture / dislocation' THEN 'Fracture/Dislocation'
WHEN u.primary_diagnosis_desc_ecds_group1 = 'Soft tissue inj / wound' THEN 'Soft tissue injury/Wound'
WHEN u.primary_diagnosis_desc_ecds_group1 IS NULL THEN 'Unknown'
ELSE u.primary_diagnosis_desc_ecds_group1 END as primary_diagnosis_group,
CASE 
WHEN u.primary_treatment_desc_ecds_group1 = 'ENT / eye / dental' THEN 'ENT/Eye/Dental'
WHEN u.primary_treatment_desc_ecds_group1 = 'Administration' THEN 'Treatment not indicated'
WHEN u.primary_treatment_desc_ecds_group1 = 'Discharge Planning' THEN 'Clinical Support/Discharge'
WHEN u.primary_treatment_desc_ecds_group1 IS NULL THEN 'Unknown'
ELSE u.primary_treatment_desc_ecds_group1 END AS primary_treatment_group,
CASE 
WHEN u.primary_investigation_desc_ecds_group1 = 'Admin' THEN 'Investigation not indicated'
WHEN u.primary_investigation_desc_ecds_group1 = 'Bedside' THEN 'Point-of-Care/Bedside'
WHEN u.primary_investigation_desc_ecds_group1 = 'Eyes / dental' THEN 'Eyes/Dental'
WHEN u.primary_investigation_desc_ecds_group1 IS NULL THEN 'Unknown'
ELSE u.primary_investigation_desc_ecds_group1 END AS primary_investigation_group,
u.is_mental_health_related_attendance,
CASE
WHEN u.acuity_desc = 'Immediate resuscitation level emergency care' THEN 'Resuscitation'
WHEN u.acuity_desc = 'Very urgent level emergency care' THEN 'Very Urgent'
WHEN u.acuity_desc = 'Urgent level emergency care' THEN 'Urgent'
WHEN u.acuity_desc = 'Standard level emergency care' THEN 'Standard'
WHEN u.acuity_desc = 'Non-urgent level emergency care' THEN 'Non Urgent'
WHEN u.acuity_desc IS NULL THEN 'Unknown'
END AS acuity_level,
CASE
WHEN u.acuity_desc = 'Immediate resuscitation level emergency care' THEN 1
WHEN u.acuity_desc = 'Very urgent level emergency care' THEN 2
WHEN u.acuity_desc = 'Urgent level emergency care' THEN 3
WHEN u.acuity_desc = 'Standard level emergency care' THEN 4
WHEN u.acuity_desc = 'Non-urgent level emergency care' THEN 5
WHEN u.acuity_desc IS NULL THEN 6
END AS acuity_level_sort,
--OUTCOME AND DISCHARGE DESTINATION
discharge_destination_group as admission_status,
CASE
WHEN discharge_destination_group = 'Admitted' THEN TRUE ELSE FALSE END AS is_admitted,
--DEMOGRAPHICS
CASE
    WHEN u.age_at_event < 0 OR u.age_at_event IS NULL THEN 'Unknown'
    WHEN u.age_at_event < 5 THEN '0-4'
    WHEN u.age_at_event < 15 THEN '5-14'
    WHEN u.age_at_event < 25 THEN '15-24'
    WHEN u.age_at_event < 35 THEN '25-34'
    WHEN u.age_at_event < 45 THEN '35-44'
    WHEN u.age_at_event < 55 THEN '45-54'
    WHEN u.age_at_event < 65 THEN '55-64'
    WHEN u.age_at_event < 75 THEN '65-74'
    WHEN u.age_at_event < 85 THEN '75-84'
    ELSE '85+'
END AS age_band_nhs,
CASE
    WHEN u.age_at_event < 0 OR u.age_at_event IS NULL THEN 0
    WHEN u.age_at_event < 5 THEN 1
    WHEN u.age_at_event < 15 THEN 2
    WHEN u.age_at_event < 25 THEN 3
    WHEN u.age_at_event < 35 THEN 4
    WHEN u.age_at_event < 45 THEN 5
    WHEN u.age_at_event < 55 THEN 6
    WHEN u.age_at_event < 65 THEN 7
    WHEN u.age_at_event < 75 THEN 8
    WHEN u.age_at_event < 85 THEN 9
    ELSE 10
END AS age_sort,
COALESCE(u.gender_desc_at_event,pds.gender) as gender,
COALESCE(u.ethnicity_at_event,pds.ethnicity_code) as ethnicity_code,
COALESCE(u.ethnicity_desc_at_event,pds.ethnicity_desc) as ethnicity,
COALESCE(u.deprivation_decile_at_event,pds.residence_imd_decile) as imd_decile_25,
COALESCE(u.lsoa_21_at_event,pds.lsoa_21) as lsoa_21,
g.residential_location = 'WNL' AS is_wnl_resident,
g.lad25_nm as borough_resident,
NVL(g.residential_location,'Unknown') as residence_group, 
CASE 
WHEN g.residential_location = 'WNL' THEN 1
WHEN g.residential_location = 'Other London' THEN 2
WHEN g.residential_location = 'Outside London' THEN 3
ELSE 4 END as residence_sort, 
g.wd25_cd as ward_code,
g.wd25_nm as ward_name,
u.attendance_count
FROM {{ ref("obt_encounter_uec") }} u
--FROM REPORTING.ACUTE.OBT_ENCOUNTER_UEC u
LEFT JOIN {{ ref('stg_dictionary_dbo_organisation')}} org2 on u.organisation_id = org2.organisation_code
--LEFT JOIN STAGING.DICTIONARY.STG_DICTIONARY_DBO_ORGANISATION org2 on u.organisation_id = org2.organisation_code
LEFT JOIN {{ ref("int_person_pds_demographics") }} pds using (sk_patient_id)
--LEFT JOIN MODELLING.POPULATION.INT_PERSON_PDS_DEMOGRAPHICS pds using (sk_patient_id)
LEFT JOIN borough_res_category g on COALESCE(u.lsoa_21_at_event,pds.lsoa_21) = g.lsoa21_cd
WHERE u.start_date >= DATEADD(
    'year', -2,
    DATE_FROM_PARTS(
        YEAR(CURRENT_DATE) - IFF(MONTH(CURRENT_DATE) < 4, 1, 0),
        4,        1
    ) )
)
--Move the Medicus consolidation before base_clean
,practice_standardised AS (
    SELECT
        b.* REPLACE (
            CASE
                WHEN b.practice_code IN (
                    'F85003','F85652','F85027','F85024',
                    'F85703','F85707','F85048','F85055',
                    'F85076','F85656','F85681','F85036',
                    'F85684'
                )
                THEN 'F85002'
                ELSE b.practice_code
            END AS practice_code
        )
    FROM base_table b
)
,base_clean as (
select
b.sk_patient_id,
b.visit_occurrence_id,
b.commissioner_code,
b.comm_group,
--tidy practice_names
b.practice_code,
CASE 
WHEN practice_code = 'Y00352' THEN 'HESA MEDICAL CENTRE'
ELSE COALESCE(
    UPPER(p.practice_name),
    b.practice_name
) END AS practice_name,
p.practice_status,
COALESCE(p.pcn_name,b.pcn_name) as pcn_name,
COALESCE(p.neighbourhood_name,b.practice_neighbourhood) as practice_neighbourhood,
COALESCE(p.registered_borough_name,b.health_borough) as health_borough,
CASE 
WHEN icb.icb_name = 'North West London' THEN 'West and North London' 
WHEN icb.icb_name IS NULL AND p.registered_borough_name IS NOT NULL THEN 'West and North London' ELSE icb.icb_name END AS icb_name,
p.practice_code IS NOT NULL AS is_wnl_registered,
--weighted populations core 
wp.core_weighted_2425,
wp.core_weighted_2526,
wp.core_weighted_2627,
b.provider_code,
wnl.provider_shorthand,
COALESCE (wnl.provider_name, b.provider_name) as provider_name,
b.site_code,
COALESCE (wnl.site_name,b.site_name) as site_name,
b.dept_type_desc,
b.attendance_date,
b.day_of_week,
b.day_of_week_sort,
b.start_time,
b.hour_of_arrival,
b.hour_of_arrival_sort,
b.is_last_12m,
b.duration,
b.is_4_hour_breach,
b.is_12_hour_breach,
b.is_72_hour_breach,
b.arrival_mode_short,
b.arrival_by_ambulance,
b.hrg_code,
b.core_hrg_desc,
b.chief_complaint_group,
b.primary_diagnosis_group,
b.primary_treatment_group,
b.primary_investigation_group,
b.is_mental_health_related_attendance,
b.acuity_level,
b.acuity_level_sort,
b.admission_status,
b.is_admitted,
b.is_wnl_resident,
b.borough_resident,
b.residence_group,
b.residence_sort,
b.age_band_nhs,
b.age_sort,
CASE 
WHEN b.gender in ('Not Known', 'Not Specified') OR b.gender IS NULL THEN 'Unknown'
ELSE b.gender END AS gender,
CASE 
WHEN b.gender = 'Male' THEN 1
WHEN b.gender = 'Female' THEN 2
ELSE 3 END AS gender_sort,
b.ethnicity_code,
--create subcateory
CASE
    WHEN b.ethnicity = 'ASIAN: Bangladeshi or British Bangladeshi' THEN 'Asian: Bangladeshi'
    WHEN b.ethnicity = 'ASIAN: Indian or British Indian' THEN 'Asian: Indian'
    WHEN b.ethnicity = 'ASIAN: Other Asian, British Asian, Asian Unspecif' THEN 'Asian: Other Asian'
    WHEN b.ethnicity = 'ASIAN: Pakistani or British Pakistani' THEN 'Asian: Pakistani'
    WHEN b.ethnicity = 'BLACK: African' THEN 'Black: African'
    WHEN b.ethnicity = 'BLACK: Any other Black background' THEN 'Black: Other Black'
    WHEN b.ethnicity = 'BLACK: Caribbean' THEN 'Black: Caribbean'
    WHEN b.ethnicity = 'MIXED: Other Mixed, Mixed Unspecified' THEN 'Mixed: Other Mixed'
    WHEN b.ethnicity = 'MIXED: White and Asian' THEN 'Mixed: White and Asian'
    WHEN b.ethnicity = 'MIXED: White and Black African' THEN 'Mixed: White and Black African'
    WHEN b.ethnicity = 'MIXED: White and Black Caribbean' THEN 'Mixed: White and Black Caribbean'
    WHEN b.ethnicity = 'OTHER: Any other ethnic group' THEN 'Other: Other'
    WHEN b.ethnicity = 'OTHER: Chinese' THEN 'Asian: Chinese'
    WHEN b.ethnicity = 'WHITE: Any other White background' THEN 'White: Other White'
    WHEN b.ethnicity = 'WHITE: British (English, Scottish, Welsh)' THEN 'White: British'
    WHEN b.ethnicity LIKE 'WHITE: Eastern European%' THEN 'White: Other White'
    WHEN b.ethnicity = 'WHITE: Irish' THEN 'White: Irish'
    WHEN b.ethnicity = 'NOT STATED' THEN 'Unknown'
    ELSE 'Unknown'
END AS ethnicity_subcategory,
--use subcateogry to define sort (lateral column alias can be used in the same select)
CASE ethnicity_subcategory
    WHEN 'Asian: Bangladeshi' THEN 1
    WHEN 'Asian: Chinese' THEN 2
    WHEN 'Asian: Indian' THEN 3
    WHEN 'Asian: Pakistani' THEN 4
    WHEN 'Asian: Other Asian' THEN 5
    WHEN 'Black: African' THEN 6
    WHEN 'Black: Caribbean' THEN 7
    WHEN 'Black: Other Black' THEN 8
    WHEN 'Mixed: White and Asian' THEN 9
    WHEN 'Mixed: White and Black African' THEN 10
    WHEN 'Mixed: White and Black Caribbean' THEN 11
    WHEN 'Mixed: Other Mixed' THEN 12
    WHEN 'Other: Arab' THEN 13
    WHEN 'Other: Other' THEN 14
    WHEN 'White: British' THEN 15
    WHEN 'White: Irish' THEN 16
    WHEN 'White: Traveller' THEN 17
    WHEN 'White: Other White' THEN 18
    ELSE 19
END AS ethsubcat_sort,
--broader group
CASE
    WHEN ethsubcat_sort BETWEEN 1 AND 5 THEN 'Asian'
    WHEN ethsubcat_sort BETWEEN 6 AND 8 THEN 'Black'
    WHEN ethsubcat_sort BETWEEN 9 AND 12 THEN 'Mixed'
    WHEN ethsubcat_sort BETWEEN 13 AND 14 THEN 'Other'
    WHEN ethsubcat_sort BETWEEN 15 AND 18 THEN 'White'
    ELSE 'Unknown'
END AS ethnicity_category,
CASE ethnicity_category
    WHEN 'Asian' THEN 1
    WHEN 'Black' THEN 2
    WHEN 'Mixed' THEN 3
    WHEN 'Other' THEN 4
    WHEN 'White' THEN 5
    ELSE 6
END AS ethcat_sort,
b.imd_decile_25,
CASE 
WHEN b.imd_decile_25 in (1,2)  THEN 'Most Deprived' 
WHEN b.imd_decile_25 in (3,4) THEN 'Second Most Deprived' 
WHEN b.imd_decile_25 in (5,6) THEN 'Third Most Deprived' 
WHEN b.imd_decile_25 in (7,8) THEN 'Second Least Deprived' 
WHEN b.imd_decile_25 in (9,10) THEN 'Least Deprived'
ELSE 'Unknown' END AS imd_quintile_25,
CASE 
WHEN b.imd_decile_25 in (1,2) THEN 1
WHEN b.imd_decile_25 in (3,4) THEN 2
WHEN b.imd_decile_25 in (5,6) THEN 3
WHEN b.imd_decile_25 in (7,8) THEN 4
WHEN b.imd_decile_25 in (9,10) THEN 5
ELSE 6 END AS imdquintile_order,
b.lsoa_21,
b.ward_code,
b.ward_name,
gla.pop_proj_2024,
gla.pop_proj_2025,
gla.pop_proj_2026,
b.attendance_count
FROM practice_standardised b
LEFT JOIN  {{ ref('practice_wnl_all') }} p using (practice_code)
--LEFT JOIN REFERENCE.PRIMARY_CARE.PRACTICE_WNL_ALL p using (practice_code)
LEFT JOIN WNL_NAMES wnl on b.provider_code = wnl.provider_code and b.site_code = wnl.site_code
LEFT JOIN {{ ref('stg_dictionary_dbo_organisation')}} org on b.practice_code = org.organisation_code
--LEFT JOIN STAGING.DICTIONARY.STG_DICTIONARY_DBO_ORGANISATION org on u.reg_practice_at_event = org.organisation_code
LEFT JOIN lookup_icb icb on icb.sk_organisation_id = org.sk_organisation_id_health_authority
--add in weighted population for 2025/26 and GLA projections for 2024-26
LEFT JOIN weighted_pop wp using (practice_code)
LEFT JOIN gla_ward_proj gla on b.ward_code = gla.ward_code
)
--add in is_registered flag and highlight on GP codes (PCN, WIC and other UEC sources that are not registered GP practices).
select 
sk_patient_id,
visit_occurrence_id,
commissioner_code,
comm_group,
NVL(practice_code,'Unknown') as practice_code,
CASE 
WHEN practice_code IS NULL THEN 'Unknown' ELSE practice_name END AS practice_name,
practice_status,
CASE 
WHEN practice_code IS NULL THEN 'Unknown'
WHEN practice_code in ('E86620','E86034') THEN 'Not in WNL PCN' 
WHEN health_borough IS NULL AND practice_code IS NOT NULL THEN 'Not WNL registered'
WHEN health_borough IS NOT NULL and practice_status = 'Closed' THEN 'Practice Closed'
ELSE pcn_name END AS pcn_name,
CASE 
WHEN practice_code IS NULL THEN 'Unknown'
WHEN health_borough IS NULL AND practice_code IS NOT NULL THEN 'Not WNL registered'
WHEN practice_code in ('E86620','E86034') THEN 'Not in WNL Neighbourhood'
WHEN health_borough IS NOT NULL and practice_status = 'Closed' THEN 'Practice Closed'
ELSE practice_neighbourhood END AS practice_neighbourhood,
CASE 
WHEN practice_code IS NULL THEN 'Unknown'
WHEN health_borough IS NULL AND practice_code IS NOT NULL THEN 'Not WNL registered'
ELSE health_borough END AS health_borough,
NVL(icb_name,'Unknown') as icb_name,
is_wnl_registered,
core_weighted_2425,
core_weighted_2526,
core_weighted_2627,
provider_code,
CASE 
    WHEN provider_code = 'RAP' THEN 'RFL'
    WHEN provider_code = 'R1H' THEN 'Barts'
    WHEN provider_code = 'RJ1' THEN 'GSTT'
    WHEN provider_code = 'RJ7' THEN 'St Georges'
    WHEN provider_code = 'RJZ' THEN 'Kings'
    WHEN provider_code = 'RQX' THEN 'Homerton'
    WHEN provider_code = 'RPY' THEN 'Royal Marsden'
    WHEN provider_code = 'RTK' THEN 'Ashford St Peters'
    WHEN provider_code = 'RWG' THEN 'West Herts'
    WHEN provider_code = 'RWH' THEN 'East North Herts'
    WHEN provider_code = 'RDU' THEN 'Frimley'
    WHEN provider_code = 'AXA' THEN 'Tower Hamlets GP Care CIC'
    WHEN provider_code = 'RAX' THEN 'Kingston Richmond'
    WHEN provider_code = 'NTV' THEN 'CSH Surrey'
    WHEN provider_code = 'RF4' THEN 'Barking, Havering and Redbridge'
    WHEN provider_code = 'RJ2' THEN 'Lewisham Greenwich'
    WHEN provider_code = 'RJ6' THEN 'Croydon Health Services'
    WHEN provider_code = 'RC9' THEN 'Bedfordshire Hospitals'
    WHEN provider_name IS NULL THEN 'Independent Sector/Other'
    WHEN provider_shorthand IS NULL THEN provider_name
    ELSE provider_shorthand END AS provider_shorthand,
NVL(provider_name,'Independent Sector/Other') as provider_name,
site_code,
site_name,
dept_type_desc,
attendance_date,
--add is_stable_date for QA checks
CASE
    WHEN attendance_date <= DATEADD(
        DAY, -15,
        DATEADD(DAY,1 - DAYOFWEEKISO(CURRENT_DATE()),CURRENT_DATE()
        )
    ) THEN TRUE ELSE FALSE
END AS IS_STABLE_DATE,
day_of_week,
day_of_week_sort,
start_time,
hour_of_arrival,
hour_of_arrival_sort,
is_last_12m,
duration,
is_4_hour_breach,
is_12_hour_breach,
is_72_hour_breach,
arrival_mode_short,
arrival_by_ambulance,
hrg_code,
core_hrg_desc,
chief_complaint_group,
primary_diagnosis_group,
primary_treatment_group,
primary_investigation_group,
is_mental_health_related_attendance,
acuity_level,
acuity_level_sort,
admission_status,
is_admitted,
is_wnl_resident,
borough_resident,
residence_group,
residence_sort,
age_band_nhs,
age_sort,
gender,
gender_sort,
ethnicity_category,
ethcat_sort,
ethnicity_subcategory,
ethsubcat_sort,
imd_decile_25,
imd_quintile_25,
imdquintile_order,
lsoa_21,
ward_code,
ward_name,
pop_proj_2024,
pop_proj_2025,
pop_proj_2026,
attendance_count,
health_borough IS NULL AND icb_name = 'West and North London' AS is_wnl_non_practice_organisation,
IFF(provider_shorthand IS NOT NULL, 'WNL', 'Other Provider') AS provider_group
from base_clean