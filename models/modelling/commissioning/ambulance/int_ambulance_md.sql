{{
    config(
        materialized='table',
        tags=['LAS', 'AMB'],
          )
}}


/*
Purpose:
Staging model for the London Ambulance Service dataset.

This model prepares the Ambulance source data (DATA_LAKE.SDL.AMB source table),
for downstream modelling and reporting.

Grain:
One row per incident per submission (incident ID + flex/freeze + meta version ID). 
Every incident has 1 freeze row and 1 or 2 flex rows.

Key Features:
• Retains all records from the source table for submissions 2025 onwards
• Submissions have not been de-duplicated
• Includes only columns required for downstream modelling and reporting
• Standardises column names to ICB snake-case naming convention
• Converts dates and timestamps to the correct data types.
• Removes unused columns.

Inclusion Criteria:
• All records from MASTER_AMB_DATA from 2025 onwards (DLP_FINANCIAL_YEAR > 2024)

Known Limitations:
• Some fields are awaiting confirmation from the legacy reporting model.
*/

SELECT  latest.*
        , latest.dlp_financial_year::int || '-' || lpad(mod(latest.dlp_financial_year::int + 1, 100), 2, '0') AS financial_year_label
        , CASE
            WHEN latest.icb IN (
                    'NHS North Central London Integrated Care Board',
                    'NHS North West London Integrated Care Board'
                               ) 
            THEN 'NHS West and North London Integrated Care Board'
            ELSE latest.icb
           END AS icb_current
        , complaint.chief_complaint AS chief_complaint_description
        , calls.call_type_meaning AS call_type_description
        , dt.ampds_code_description AS determinant_code_description
        , doh.doh_category_desc AS doh_category_description
        , incident.incident_code_desc AS incident_code_description
        , subcat.subcategory_desc AS subcategory_description
        , illness1.illness_code_desc AS illness_code_1_desc
        , illness2.illness_code_desc AS illness_code_2_desc
        , hrg_call.hrg_code_name AS call_hrg_code_name
        , hrg_call.hrg_code_desc AS call_hrg_code_desc
        , hrg_inc.hrg_code_name AS incident_hrg_code_name
        , hrg_inc.hrg_code_desc AS incident_hrg_code_desc
        -- Outcome grouping, copied from 2026-27 LAS 999 Dashboard's Query1 (Dec 2026)
        , CASE
            WHEN latest.incident_hrg_code = '2' THEN 'Hear and Treat'
            WHEN latest.incident_hrg_code = '3' THEN 'See and Treat'
            WHEN latest.incident_hrg_code = '4' AND latest.conveyance_group_revised = 'ED'
                THEN 'See and Convey - ED Only'
            WHEN latest.incident_hrg_code = '4'
                AND (latest.conveyance_group_revised = 'Specialist'
                     OR latest.department_type_flag IN ('ACS', 'Arrhythmia'))
                THEN 'Conveyed to Specialist ED - HASU/Cath Lab'
                WHEN latest.incident_hrg_code = '4' THEN 'See and Convey - Other/ACP'
            END AS outcome_group
FROM    {{ ref('stg_ambulance_md_latest') }} AS latest
LEFT JOIN {{ref('las_chief_complaint')}} AS complaint
    ON upper(trim(latest.chief_complaint_code)) = upper(trim(complaint.chief_complaint_code))
LEFT JOIN {{ref('las_call_types')}} AS calls
    ON upper(trim(latest.call_type)) = upper(trim(calls.call_type))
LEFT JOIN {{ref('las_determinant_codes')}} AS dt
    ON upper(trim(latest.determinant_code)) = upper(trim(dt.ampds_code))
LEFT JOIN {{ref('las_doh_category')}} AS doh
    ON upper(trim(latest.do_h_category)) = upper(trim(doh.doh_category))
LEFT JOIN {{ ref('las_incident_codes') }} AS incident
    ON upper(trim(latest.incident_code)) = upper(trim(incident.incident_code))
LEFT JOIN {{ ref('las_subcategory') }} AS subcat
    ON upper(trim(latest.sub_category)) = upper(trim(subcat.subcategory))
LEFT JOIN {{ ref('las_illness_codes') }} AS illness1
    ON upper(trim(latest.illness_code_1)) = upper(trim(illness1.illness_code))
LEFT JOIN {{ ref('las_illness_codes') }} AS illness2
    ON upper(trim(latest.illness_code_2)) = upper(trim(illness2.illness_code))
LEFT JOIN {{ ref('las_hrg_codes') }} AS hrg_call
    ON upper(trim(latest.call_hrg_code)) = upper(trim(hrg_call.hrg_code))
LEFT JOIN {{ ref('las_hrg_codes') }} AS hrg_inc
    ON upper(trim(latest.incident_hrg_code)) = upper(trim(hrg_inc.hrg_code))