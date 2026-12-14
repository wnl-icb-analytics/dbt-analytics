{{
    config(
        materialized='table',
        tags=['LAS', 'AMB'],
          )
}}

/* 
Purpose:
Works out which file is the latest submission for each provider, financial year & month.
The same ambulance incident can appear more than once (ie flex and then freeze).
This model provides the list of the newest file for each period only containing file ids
and the period each file covers.
stg_ambulance_md_latest joins the staging table (stg_ambulance_master_data) to this model, 
so that only the rows from the newest files are kept and each ambulance incident appears once.

Grain:
One row per provider, financial year & month, holding the newest file.

Key Features:
- Picks the newest file using the highest meta_file_id as there is no loaded date column.
- Used by stg_ambulance_md_latest which inner joins to this model.

Known Limitations: 
meta_file_id is assumed to increase with load order.

*/

WITH CTE_ALL_FILES AS
(
    SELECT DISTINCT
        meta_file_id
        , meta_provider_code
        , dlp_financial_year
            , dlp_financial_month
        , meta_partition_date
    FROM    {{ ref('stg_ambulance_master_data') }}
)

, CTE_RANKED_FILES AS
(
    SELECT
        *
        , ROW_NUMBER() OVER (PARTITION BY meta_provider_code, dlp_financial_year, dlp_financial_month ORDER BY meta_file_id DESC) AS file_rank
    FROM CTE_ALL_FILES
)

SELECT
    meta_file_id
    , meta_provider_code
    , dlp_financial_year
    , dlp_financial_month
    , meta_partition_date
FROM CTE_RANKED_FILES
WHERE file_rank = 1