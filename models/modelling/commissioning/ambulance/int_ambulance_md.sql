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
        , lcc.ChiefComplaintCode_Desc as chief_complaint_description
    

FROM    {{ ref('stg_ambulance_md_latest') }} as latest
LEFT JOIN {{ref('las_chief_complaint')}} as lcc
    ON upper(trim(latest.chief_complaint_code)) = upper(trim(lcc.ChiefComplaintCode))

