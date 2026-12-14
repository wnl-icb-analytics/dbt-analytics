{{
    config(
        materialized='table',
        tags=['LAS', 'AMB'],
          )
}}

/* 
Purpose:
The staging model holds every submission meaning the same ambulance incident can appear in
more than one file (ie. flfex and then freeze). This model keeps only the newest file for 
each provider, financial year & month, so that each incident only appears once.

How built:
Inner joined stg_ambulance_master_data to stg_ambulance_md_latest_submission to keep only the rows from the newest files.

Grain:
One row per ambulance incident, from the latest submission only.
The most recent month is flex and the earlier months are freeze.

Key Features:
Returns the same columns as stg_ambulance_master_data.

Known Limitations: 
- Relies on stg_ambulance_md_latest_submission picking the newest file using meta_file_id.
  (to confirm with end-user) 
- 3 flex incidents are known to have two rows with different conveying times,
  so they may still appear twice. To check after the first run.

*/

SELECT  master.*
FROM    {{ ref('stg_ambulance_master_data') }} AS master
INNER JOIN {{ ref('stg_ambulance_md_latest_submission') }} AS latest
    ON master.meta_file_id = latest.meta_file_id