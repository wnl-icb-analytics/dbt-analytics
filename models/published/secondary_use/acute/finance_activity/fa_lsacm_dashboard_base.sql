{{
    config(
        materialized='view',
       tags=['fa_checks'])
}}
--replacement model in published layer for the wnl_fa_monthly view reporting.fa.wnl_fa_monthly.

--Gets the latest LSACM file for each provider for 202627 - selecting latest version and latest month.
WITH latest_files AS (
SELECT
    r.dv_provider_code as provider_code,
    r.file_id AS fileid,
    CONCAT(r.financial_year,RIGHT(TO_VARCHAR(r.financial_year + 1), 2) ) AS financial_year,
    r.financial_month as latest_month
FROM {{ ref('stg_sdl_meta_file_registry') }} r
--FROM STAGING.SDL.STG_SDL_META_FILE_REGISTRY r
LEFT JOIN {{ ref('fa_lsacm_submission_dates') }} s on s.submission_year = r.financial_year and s.fy_submission_month_number = r.financial_month
--LEFT JOIN MODELLING.CONTRACTING.FA_LSACM_SUBMISSION_DATES s on s.submission_year = r.financial_year and s.fy_submission_month_number = r.financial_month
WHERE dv_provider_code IN (
        'RAP','RAL','RKE','RRV','RAN','RP4','RP6','R1K','RYJ','RQM','RAS',
        'R1H', -- Barts
        'RJ1', -- GSTT
        'RJ7', -- St George's
        'RJZ', -- King's
        'RQX',  -- Homerton
        'RPY', -- The Royal Marsden NHS Foundation Trust
        'RTK', -- Ashford AND St Peter's Hospitals NHS Foundation Trust
        'RWG', -- West Hertfordshire Teaching Hospitals NHS Trust
        'RWH', -- East AND North Hertfordshire Teaching NHS Trust
        'RDU') -- Frimley Health NHS Foundation Trust
AND r.feed = 'LSACM'
--latest financial year AND latest month submitted AND latest version submitted and exc;lude early submissions
AND r.financial_year = (SELECT MAX(financial_year) FROM {{ ref('stg_sdl_meta_file_registry') }} WHERE feed = 'LSACM')
--AND r.financial_year = (SELECT MAX(financial_year) FROM STAGING.SDL.STG_SDL_META_FILE_REGISTRY WHERE feed = 'LSACM') 
--exclude premature submissions
AND s.submission_date < CURRENT_DATE()
QUALIFY ROW_NUMBER() OVER (PARTITION BY r.dv_provider_code ORDER BY r.financial_month DESC,file_version DESC) = 1
)
/*make a new freeze file CTE from STG_LSACM_LATEST to replace static file in the view - 
historical files from 2024-25 to 2025-26 group by meta_recipient_code otherwise some NHSE activity will be excluded
Any activity assocatied with other commissioning bodies is filtered out in the next step*/
,freeze_files AS (
select distinct dv_provider_code as provider_code, fileid , dv_financial_year as financial_year
from (
select acm.dv_provider_code, acm.meta_recipient_code, acm.dv_financial_year, acm.dv_financial_month, MAX(acm.meta_file_id) AS fileid
FROM {{ ref('stg_lsacm_latest')}} acm
--FROM  STAGING.SLAM.STG_LSACM_LATEST acm
WHERE dv_financial_year BETWEEN '202425' AND '202526'
AND acm.dv_provider_code IN (
        'RAP','RAL','RKE','RRV','RAN','RP4','RP6','R1K','RYJ','RQM','RAS',
        'R1H', -- Barts
        'RJ1', -- GSTT
        'RJ7', -- St George's
        'RJZ', -- King's
        'RQX',  -- Homerton
        'RPY', -- The Royal Marsden NHS Foundation Trust
        'RTK', -- Ashford AND St Peter's Hospitals NHS Foundation Trust
        'RWG', -- West Hertfordshire Teaching Hospitals NHS Trust
        'RWH', -- East AND North Hertfordshire Teaching NHS Trust
        'RDU')
    GROUP BY ALL
    ) a
)
--combine all file ids and add friendly provider name
,all_files as (
select distinct
CASE 
    WHEN a.provider_code = 'RAP' THEN 'RFL'
    WHEN a.provider_code = 'R1H' THEN 'Barts'
    WHEN a.provider_code = 'RJ1' THEN 'GSTT'
    WHEN a.provider_code = 'RJ7' THEN 'St Georges'
    WHEN a.provider_code = 'RJZ' THEN 'Kings'
    WHEN a.provider_code = 'RQX' THEN 'Homerton'
    WHEN a.provider_code = 'RPY' THEN 'Royal Marsden'
    WHEN a.provider_code = 'RTK' THEN 'Ashford St Peters'
    WHEN a.provider_code = 'RWG' THEN 'West Herts'
    WHEN a.provider_code = 'RWH' THEN 'East North Herts'
    WHEN a.provider_code = 'RDU' THEN 'Frimley'
    ELSE n.provider_shorthand END AS providername, 
CASE
    WHEN a.provider_code in ('RAP','RAL','RKE','RRV','RAN','RP4','RP6','R1K','RYJ','RQM','RAS') then 'WNL'
    ELSE 'Major OOS' END AS providertype,
            a.*,
from (
select provider_code, fileid , financial_year
FROM latest_files
UNION
select *
FROM freeze_files
) a
LEFT JOIN {{ ref('stg_reference_wnl_reporting_names') }} n using (provider_code)
--LEFT JOIN STAGING.REFERENCE.STG_REFERENCE_WNL_REPORTING_NAMES n using (provider_code)
)
-- filtered acm simplified to remove the UNION and select only relevant columns and limit by commissioner
,filtered_acm AS (
 SELECT
    acm.meta_file_id, 
    --add latest month for filtering pages in the dashboard
    lf.latest_month,
    acm.dv_financial_month,
    acm.dv_financial_year,
    acm.commissioner_code,
    fr.providername,
    fr.providertype,
    acm.dv_provider_code,
    acm.site_of_treatment_code,  
    acm.point_of_delivery_code,
    acm.local_point_of_delivery_code,
    acm.point_of_delivery_further_detail_code,
    acm.local_point_of_delivery_description,
    acm.point_of_delivery_further_detail_description,
    acm.tariff_code,
    acm.national_tariff_indicator,
    acm.national_tariff_pb_r_flag,
    acm.dv_actual_market_forces_factor,
    acm.activity_treatment_function_code,
     -- this specialty code is null but keep in as placeholder
    -- acm.main_specialty_code,
    acm.local_sub_specialty_code,
    acm.reporting_type_indicator,
    acm.commissioned_service_category_code,
    acm.service_code,
    acm.dv_actual_activity,
    acm.dv_actual_price,
    acm.dv_planned_activity,
    acm.dv_planned_price
    FROM {{ ref('stg_lsacm')}} acm
    --FROM STAGING.SLAM.STG_LSACM acm
    INNER JOIN all_files fr
        ON acm.meta_file_id = fr.fileid
        --prevent other site activity from being included for WH and Kings under the same file identifier
        AND acm.dv_provider_code = fr.provider_code
    LEFT JOIN latest_files lf
        ON acm.dv_provider_code = lf.provider_code
    WHERE acm.commissioner_code IN (
        '07X','07M','08H','08D','07R','93C','07P','07W','07Y',
        '08C','08E','08G','08Y','09A','W2U3Z','Y05','T04',
        'Z9B2Z','QMJ','QRV','13R','13Q'
    )
    AND (
    /* Retain historical files for providers RAP no longer submitting */
    lf.provider_code IS NULL

    /* Retain complete previous financial years */
    OR acm.dv_financial_year < lf.financial_year

    /* Restrict current year to latest submitted month */
    OR (
        acm.dv_financial_year = lf.financial_year
        AND acm.dv_financial_month <= lf.latest_month
    )
)
)
--Main SELECT:

SELECT 
    acm.meta_file_id,
    acm.latest_month,
    acm.dv_financial_year AS financialyear,
        to_varchar(
        decode(
            acm.dv_financial_month,
            1,  '01-Apr',
            2,  '02-May',
            3,  '03-Jun',
            4,  '04-Jul',
            5,  '05-Aug',
            6,  '06-Sep',
            7,  '07-Oct',
            8,  '08-Nov',
            9,  '09-Dec',
            10, '10-Jan',
            11, '11-Feb',
            12, '12-Mar'
        )
    ) AS finmonth_label,
    acm.dv_financial_month AS dv_financialmonth,
    acm.dv_financial_year AS dv_financialyear,
    acm.commissioner_code,
     --COMM GROUP
    CASE
        WHEN commissioner_code in (
            '07X','07M','08H','08D','07R','93C','07P','07W','07Y',
            '08C','08E','08G','08Y','09A','W2U3Z','Y05','T04',
            'Z9B2Z','QMJ','QRV'
        ) then 'WNL'
        WHEN commissioner_code in ('13R','13Q') then 'NHSE'
        ELSE 'Other' END AS wnl_flag,
    acm.providertype,
    acm.dv_provider_code,
    acm.providername,
    org1.organisation_name,
    acm.site_of_treatment_code,
    org2.organisation_name AS organisation_site_name,
    acm.point_of_delivery_code,
    acm.local_point_of_delivery_code,
    CASE --outpatients
        WHEN acm.tariff_code ILIKE any ('WF01B%','WF02B%','WF01D%','WF02D%') then 'Outpatient Firsts'
        WHEN acm.tariff_code ILIKE any ('WF01A%','WF02A%','WF01C%','WF02C%') then 'Outpatient Follow-ups'
        WHEN pod_group = 'Outpatients' then iff(hrg.hrg_code is not null,'Outpatient Procedures','Outpatient Other')
        --maternity/NELNE
        WHEN left(acm.tariff_code,4) in ('NZ01','NZ02','NZ03','NZ11','NZ12','NZ13','NZ14','NZ15','NZ25'
                                     ,'NZ30','NZ31','NZ32','NZ33','NZ34','NZ40','NZ41','NZ42','NZ43'
                                     ,'NZ44','NZ50','NZ51')
                                     then 'Maternity - Deliveries'
        WHEN acm.tariff_code ILIKE 'NZ%' then 'Maternity - Non-deliveries'
        WHEN acm.point_of_delivery_code in ('NELNE','NELNEXBD') or acm.point_of_delivery_code = 'NEL' AND tariff_code ILIKE 'PB%' then 'Neonates AND Transfers'
        WHEN pod_group = 'Maternity' then 'Maternity - Pathways'
        --ambulatory AND SDEC
        WHEN dv_provider_code = 'RKE' AND local_sub_specialty_code in ('100AMB','300AMB') then 'Ambulatory Care'
        WHEN dv_provider_code = 'RRV' AND point_of_delivery_further_detail_code in ('SDEC','CYPSDEC') then 'Same Day Emergency Care'
        WHEN dv_provider_code = 'RYJ' AND tariff_code = 'AEC' then 'Same Day Emergency Care'
        WHEN dv_provider_code = 'RAL' AND tariff_code = 'SDECED' then 'Same Day Emergency Care'
        WHEN dv_provider_code = 'RAS' AND tariff_code = 'SDEC' then 'Same Day Emergency Care'
        --ICH PTS
        WHEN dv_provider_code = 'RYJ' AND point_of_delivery_further_detail_code LIKE '%PTS%' THEN 'Patient Transport Service'
        ELSE pod_group
    END AS podgroupoverview,
    acm.point_of_delivery_further_detail_code,
    acm.local_point_of_delivery_description,
    acm.point_of_delivery_further_detail_description,
    acm.tariff_code,
    hrg.hrg_description as tariff_description,
    hrg.hrg_chapter,
    hrg.hrg_subchapter,
    sp.specialty_name,
    sp.specialty_category,
    acm.dv_actual_market_forces_factor,
    acm.activity_treatment_function_code,
    -- main_specialty_code - IS NULL,
    to_varchar(acm.local_sub_specialty_code) AS local_sub_specialty_code,
    reporting_type_indicator AS dv_reporting_type,
    acm.commissioned_service_category_code,
    cs.funding_status as cscc_funding_status,
    acm.service_code,
    ser.current_funding_status as service_code_funding_status,
    CASE
        WHEN (
            acm.point_of_delivery_code in ('UNBCHEMO','UNBRAD','UNBRTHPY','OPUNB','UNBOTHER', 'IPUNB','UNBPALL','OPUNBRAD','DRUG','DEVICE')
            or acm.local_point_of_delivery_code in ('AIP','PIP','DACARD')
            or acm.tariff_code like 'RDN%'
            or acm.tariff_code like 'RDP%'
        )
        AND (
            acm.tariff_code not in ('RA28Z','RA29Z')
            or acm.tariff_code is null
        )
        AND (
            acm.point_of_delivery_further_detail_code not in ('FIN-INT','FIN-TBFT','FIN-DIRACC','FIN-COMMID')
            or acm.point_of_delivery_further_detail_code is null
        )
        AND (
            acm.tariff_code not like 'SD%'
            or acm.tariff_code is null
        )
        then 'Variable'
        WHEN (
            acm.point_of_delivery_code in ('EL','ELXBD','DC','OPPROC','OPPROCFA','OPPROCFUP','OPFAMPCL','OPFASPCL')
            or left(acm.tariff_code, 5) in ('WF01B','WF02B','WF01D','WF02D')
        )
        then 'Elective' ELSE 'Fixed'
    END AS api_type,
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
    WHEN tariff_code = 'UZ01Z' then 'Uncoded HRG'
      WHEN ifnull(national_tariff_indicator,national_tariff_pb_r_flag) in ('Y','y','1') then 'National'
      WHEN ifnull(national_tariff_indicator,national_tariff_pb_r_flag) is null      then 'National'
      WHEN ifnull(national_tariff_indicator,national_tariff_pb_r_flag) in ('N','n','0') then 'Local'
      ELSE 'Unknown' END costing_type,
    acm.dv_actual_activity AS activity,
    acm.dv_actual_price AS price,
    acm.dv_planned_activity AS activity_plan,
    acm.dv_planned_price AS price_plan

from filtered_acm acm
LEFT JOIN {{ ref('stg_dictionary_dbo_organisation')}} org1
--LEFT JOIN STAGING.DICTIONARY.STG_DICTIONARY_DBO_ORGANISATION ORG1
    on acm.dv_provider_code = org1.organisation_code

LEFT JOIN {{ ref('stg_dictionary_dbo_organisation')}} org2
--LEFT JOIN STAGING.DICTIONARY.STG_DICTIONARY_DBO_ORGANISATION ORG2
    on acm.site_of_treatment_code = org2.organisation_code

LEFT JOIN {{ ref('stg_reference_pod_group_mapping')}} pod
--LEFT JOIN STAGING.REFERENCE.STG_REFERENCE_POD_GROUP_MAPPING POD
    on CONCAT(
        coalesce(acm.point_of_delivery_code, '?'),
        coalesce(acm.local_point_of_delivery_code, '?'),
        coalesce(acm.local_point_of_delivery_description, '?')
    ) = pod.pod_lookup

LEFT JOIN {{ ref('stg_dictionary_dbo_hrg')}} hrg
--LEFT JOIN STAGING.DICTIONARY.STG_DICTIONARY_DBO_HRG HRG
    on left(acm.tariff_code,5) = hrg.hrg_code

--simplified join for TFC because main_specialty_code is not populated in LSACM
LEFT JOIN {{ ref('stg_dictionary_dbo_specialties')}} sp
--LEFT JOIN STAGING.DICTIONARY.STG_DICTIONARY_DBO_SPECIALTIES SP
ON  ACM.ACTIVITY_TREATMENT_FUNCTION_CODE = SP.BK_SPECIALTY_CODE

--replaced with service_code latest file
LEFT JOIN {{ ref('pss_service_code') }} ser 
--LEFT JOIN REFERENCE.DATA_DICTIONARY.PSS_SERVICE_CODE SER 
ON UPPER(acm.service_code) = ser.service_code

--added extra file for CSCC codes AND delegation
LEFT JOIN {{ ref('nhs_dd_commissioned_service_category') }} cs 
--LEFT JOIN REFERENCE.DATA_DICTIONARY.NHS_DD_COMMISSIONED_SERVICE_CATEGORY cs 
on acm.commissioned_service_category_code = cs.code




