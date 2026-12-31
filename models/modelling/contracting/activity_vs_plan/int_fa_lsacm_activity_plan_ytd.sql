
{{
    config(
        materialized='table',
        tags=['fa_checks'])
}}
--get all latest data for plan activity checking every month by joining to latest data meta_file_id
WITH wnl_reporting_names AS (
    SELECT DISTINCT
        provider_code,
        provider_shorthand,
        provider_name
        FROM {{ ref('stg_reference_wnl_reporting_names') }}
    --FROM STAGING.REFERENCE.STG_REFERENCE_WNL_REPORTING_NAMES
)
,expected_providers as (
/*    Using current provider list rather than historical is safer because providers may enter or leave the submission programme. */
    select distinct
        l.provider_code,
        l.provider_type,
        l.organisation_name as provider_name,
        CASE 
            WHEN l.provider_code = 'R1H' THEN 'Barts'
            WHEN l.provider_code = 'RJ1' THEN 'GSTT'
            WHEN l.provider_code = 'RJ7' THEN 'St Georges'
            WHEN l.provider_code = 'RJZ' THEN 'Kings'
            WHEN l.provider_code = 'RQX' THEN 'Homerton'
            WHEN l.provider_code = 'RPY' THEN 'Royal Marsden'
            WHEN l.provider_code = 'RTK' THEN 'Ashford St Peters'
            WHEN l.provider_code = 'RWG' THEN 'West Herts'
            WHEN l.provider_code = 'RWH' THEN 'East North Herts'
            WHEN l.provider_code = 'RDU' THEN 'Frimley'
            ELSE n.provider_shorthand END AS provider_shorthand
        FROM {{ ref('int_fa_lsacm_monthly_sub_ytd_latest') }} l
    --FROM MODELLING.CONTRACTING.INT_FA_LSACM_MONTHLY_SUB_YTD_LATEST l
    LEFT JOIN wnl_reporting_names n  using (provider_code)
)
--USE STAGED LSacm DATA JOINING TO LATEST SUBMISSION DATA BY META_FILE_ID
,latest_submissions AS (
SELECT
acm.meta_file_id,
acm.dv_provider_code as provider_code,
org.provider_type,
org.provider_name,
org.provider_shorthand,
acm.dv_financial_month as financial_month,
ls.submitted_row_count,
ls.submission_status,
ls.file_version,
acm.commissioner_code,
o.organisation_name as commissioner_name,
acm.point_of_delivery_code,
acm.local_point_of_delivery_description,
--POD GROUP
CASE --outpatients
    WHEN acm.tariff_code ILIKE any ('WF01B%','WF02B%','WF01D%','WF02D%') then 'Outpatient Firsts'
    WHEN acm.tariff_code ILIKE any ('WF01A%','WF02A%','WF01C%','WF02C%') then 'Outpatient Follow-ups'
    WHEN pod.pod_group = 'Outpatients' then iff(hrg.hrg_code is not null,'Outpatient Procedures','Outpatient Other')
    --maternity/NELNE
    WHEN left(acm.tariff_code,4) in ('NZ01','NZ02','NZ03','NZ11','NZ12','NZ13','NZ14','NZ15','NZ25'
                                 ,'NZ30','NZ31','NZ32','NZ33','NZ34','NZ40','NZ41','NZ42','NZ43'
                                 ,'NZ44','NZ50','NZ51')
                                 then 'Maternity - Deliveries'
    WHEN acm.tariff_code ILIKE 'NZ%' then 'Maternity - Non-deliveries'
    WHEN acm.point_of_delivery_code in ('NELNE','NELNEXBD') or acm.point_of_delivery_code = 'NEL' AND acm.tariff_code ILIKE 'PB%' then 'Neonates AND Transfers'
    WHEN pod.pod_group = 'Maternity' then 'Maternity - Pathways'
    --ambulatory AND SDEC
    WHEN acm.dv_provider_code = 'RKE' AND acm.local_sub_specialty_code in ('100AMB','300AMB') then 'Ambulatory Care'
    WHEN acm.dv_provider_code = 'RRV' AND acm.point_of_delivery_further_detail_code in ('SDEC','CYPSDEC') then 'Same Day Emergency Care'
    WHEN acm.dv_provider_code = 'RYJ' AND acm.tariff_code = 'AEC' then 'Same Day Emergency Care'
    WHEN acm.dv_provider_code = 'RAL' AND acm.tariff_code = 'SDECED' then 'Same Day Emergency Care'
    WHEN acm.dv_provider_code = 'RAS' AND acm.tariff_code = 'SDEC' then 'Same Day Emergency Care'
    --ICH PTS
    WHEN acm.dv_provider_code = 'RYJ' AND acm.point_of_delivery_further_detail_code LIKE '%PTS%' THEN 'Patient Transport Service'
    ELSE pod.pod_group
END AS pod_group,
--commissioned service category codes
acm.commissioned_service_category_code,
CASE 
WHEN acm.commissioned_service_category_code = 11 THEN 'Integrated Care Board' ELSE
REGEXP_REPLACE(
    INITCAP(LOWER(cs.short_description)),
    '\\bNhs\\b','NHS')  END AS cscc_name,
CASE WHEN acm.commissioned_service_category_code = 11 or cs.code is null THEN 'Code fix required' ELSE 'Valid' END AS cscc_dq,
CASE 
WHEN acm.commissioned_service_category_code = 11 THEN 'ICB-commissioned' 
ELSE cs.funding_status END AS cscc_funding_status,
--service codes
acm.service_code,
REGEXP_REPLACE(
  REGEXP_REPLACE(
    REGEXP_REPLACE(
      INITCAP(LOWER(ser.service_code_description)),
      '\\bNhs\\b', 'NHS'),'\\bHiv\\b', 'HIV'),'\\bLvhc\\b', 'LVHC'
) AS service_code_desc,
INITCAP(LOWER(ser.icb_delegation_26_27)) as icb_delegation_26_27,
ser.current_funding_status as service_code_funding_status,
CASE 
WHEN acm.service_code IS NOT NULL and ser.service_code IS NULL THEN 'Invalid Code' 
WHEN RIGHT(acm.service_code, 1) REGEXP '[a-z]' THEN 'Code fix required'
WHEN acm.service_code IS NULL THEN 'Missing Code'
ELSE 'Valid' END AS service_code_dq,
 --define SPEC_COMM_FLAG for reporting. icb_delegation_26_27 = 'BLUE' is locally commissioned so use the CSSC code for Funding Status. 202526 is the same delegation as 202627
CASE
 -- COMMISSIONER OVERRIDE
    WHEN acm.commissioner_code IN ('13Q','13R')
        THEN 'Retained'
        
 -- ICB-COMMISSIONED EXCEPTIONS
    WHEN acm.service_code = 'CCGPS08S_EXC'
         OR acm.service_code = 'NULL'
         OR acm.service_code IS NULL
         OR acm.service_code LIKE '%99999%'
        THEN 'ICB-commissioned'
        
 -- SPECIAL SERVICE CODES: XXX AND TOP
  WHEN UPPER(acm.service_code) LIKE ANY ('%XXX', '%TOP%')
     AND ser.service_code IS NOT NULL
    THEN COALESCE(cs.funding_status, 'Retained')
    
 -- LOCALLY AGREED FUNDING: USE CSCC
    WHEN ser.icb_delegation_26_27 <> 'BLUE'
        THEN ser.current_funding_status
        
-- STANDARD FUNDING: USE SERVICE CODE
    WHEN ser.icb_delegation_26_27 = 'BLUE'
        THEN cs.funding_status

    ELSE 'Invalid Service Code'
END AS spec_comm_flag, 
CASE
        WHEN acm.commissioner_code in (
            '07X','07M','08H','08D','07R','93C','07P','07W','07Y',
            '08C','08E','08G','08Y','09A','W2U3Z','Y05','T04',
            'Z9B2Z','QMJ','QRV'
        ) THEN 'WNL'
        WHEN acm.commissioner_code in ('13R','13Q') THEN 'NHSE'
        ELSE 'Other' END AS comm_group,
acm.dv_actual_activity as activity_actual,
acm.dv_planned_activity as activity_plan,
acm.dv_actual_price AS price_actual,
acm.dv_planned_price AS price_plan
FROM {{ ref('stg_lsacm') }} acm
--FROM STAGING.SLAM.STG_LSACM acm
--join on latest file submitted
INNER JOIN {{ ref('int_fa_lsacm_monthly_sub_ytd_latest') }} ls using (meta_file_id)
--INNER JOIN MODELLING.CONTRACTING.INT_FA_LSACM_MONTHLY_SUB_YTD_LATEST ls on ls.meta_file_id = acm.meta_file_id 
LEFT JOIN {{ ref('stg_dictionary_dbo_organisation') }} o on acm.commissioner_code = o.organisation_code
--LEFT JOIN STAGING.DICTIONARY.STG_DICTIONARY_DBO_ORGANISATION o on acm.commissioner_code = o.organisation_code
LEFT JOIN {{ ref('pss_service_code') }} ser on UPPER(acm.service_code) = ser.service_code
--LEFT JOIN REFERENCE.DATA_DICTIONARY.PSS_SERVICE_CODE ser on UPPER(acm.service_code) = ser.service_code
LEFT JOIN {{ ref('nhs_dd_commissioned_service_category') }} cs on acm.commissioned_service_category_code = cs.code
--LEFT JOIN REFERENCE.DATA_DICTIONARY.NHS_DD_COMMISSIONED_SERVICE_CATEGORY cs on acm.commissioned_service_category_code = cs.code
INNER JOIN expected_providers org on acm.dv_provider_code = org.provider_code
LEFT JOIN {{ ref('stg_reference_pod_group_mapping')}} pod
--LEFT JOIN STAGING.REFERENCE.STG_REFERENCE_POD_GROUP_MAPPING POD
    on CONCAT(
        coalesce(acm.point_of_delivery_code, '?'),
        coalesce(acm.local_point_of_delivery_code, '?'),
        coalesce(acm.local_point_of_delivery_description, '?')
    ) = pod.pod_lookup
LEFT JOIN {{ ref('stg_dictionary_dbo_hrg')}} hrg on left(acm.tariff_code,5) = hrg.hrg_code
--LEFT JOIN STAGING.DICTIONARY.STG_DICTIONARY_DBO_HRG HRG on left(acm.tariff_code,5) = hrg.hrg_code
)
select *
from latest_submissions
--add in NHSE activity as well as WNL
where comm_group in ('WNL','NHSE')