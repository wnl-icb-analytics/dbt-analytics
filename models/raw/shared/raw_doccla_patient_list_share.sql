{{
    config(
        description="Raw layer (Doccla's current BEVC enrolment list for the RFL direct share.). 1:1 passthrough with cleaned column names. \nSource: DATA_LAKE.DOCCLA.PATIENT_LIST_SHARE \ndbt: source(''doccla'', ''PATIENT_LIST_SHARE'') \nColumns:\n  SK_PATIENT_ID -> sk_patient_id\n  ENROLLED_AT -> enrolled_at\n  DISCHARGED_AT -> discharged_at\n  OPT_OUT_FLAG -> opt_out_flag"
    )
}}
select
    "SK_PATIENT_ID" as sk_patient_id,
    "ENROLLED_AT" as enrolled_at,
    "DISCHARGED_AT" as discharged_at,
    "OPT_OUT_FLAG" as opt_out_flag
from {{ source('doccla', 'PATIENT_LIST_SHARE') }}
