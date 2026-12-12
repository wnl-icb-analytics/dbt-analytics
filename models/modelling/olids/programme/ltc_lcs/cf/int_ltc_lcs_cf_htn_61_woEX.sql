{{ config(materialized='table') }}

-- LTC LCS HTN case finding: ICB_CF_HTN_61_woEX (UCLP Priority Group 1, highest risk), pre-Rule-1 population.
-- Keep the latest record across the full 22-code systolic or diastolic pool.
-- Test that same record against the clinic/home code set before its numeric threshold.
-- Canon: docs/emis_specs/ltc_lcs_r5/casefinding/specs/conditions/hypertension/icb-cf-htn-61.md
--
-- Start = int_ltc_lcs_cf_htn_base. Include if ANY arm's LATEST reading meets its threshold:
--   clinic systolic  (latest full pool, code IN vs2) >= 180
--   clinic diastolic (latest full pool, code IN vs4) >= 120
--   home   systolic  (latest full pool, code IN vs5) >= 170   (vs5 home/ABPM incl "24 hour")
--   home   diastolic (latest full pool, code IN vs6) >= 115   (vs6 home/ABPM incl "24 hour")
-- vs1 is a [COLLISION] (1-code screening marker in the headline report) -> pin the woEX id
--   9f24e551-90ff-610d-61e7-ca822a831953 (22-code combined systolic set).
-- Consumed by int_ltc_lcs_cf_htn_61 (adds Rule 1 screening exclusion) and by the
-- mutual-exclusivity of 62/63/65/66_woEX.

with base as (
    select person_id
    from {{ ref('int_ltc_lcs_cf_htn_base') }}
),

systolic as (
    {{ get_ltc_lcs_latest_bp_component(
        "9f24e551-90ff-610d-61e7-ca822a831953", "uclp_pg1_highest_risk_vs2", "uclp_pg1_highest_risk_vs5"
    ) }}
),
diastolic as (
    {{ get_ltc_lcs_latest_bp_component(
        "uclp_pg1_highest_risk_vs3", "uclp_pg1_highest_risk_vs4", "uclp_pg1_highest_risk_vs6"
    ) }}
),

bp_eligible as (
    select person_id from systolic
    where clinic_value >= 180 or home_value >= 170
    union
    select person_id from diastolic
    where clinic_value >= 120 or home_value >= 115
)

select distinct b.person_id
from base as b
inner join bp_eligible as e
    on b.person_id = e.person_id
