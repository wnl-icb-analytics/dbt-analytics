{{ config(materialized='ephemeral') }}

-- Doccla calls this field SK_PATIENT_ID but sends the HxFlake pseudonym.
select
    upper(trim(sk_patient_id)) as hx_id,
    enrolled_at,
    discharged_at,
    opt_out_flag
from {{ ref('raw_doccla_patient_list_share') }}
