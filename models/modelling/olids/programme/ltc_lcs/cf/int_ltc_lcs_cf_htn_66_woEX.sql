{{ config(materialized='table') }}

-- LTC LCS HTN case finding: ICB_CF_HTN_66_woEX (UCLP Priority Group 3b), pre-Rule-1 population.
-- Keep the latest record across the full 22-code systolic or diastolic pool.
-- Test that same record against the clinic/home code set before its numeric threshold.
-- The same code test applies to both inclusion and the age-80 low-BP exclusions.
-- Canon: docs/emis_specs/ltc_lcs_r5/casefinding/specs/conditions/hypertension/icb-cf-htn-66.md
--
-- Start = int_ltc_lcs_cf_htn_base. Net logic:
--   INCLUDE stage-1 BP:
--     clinic systolic  (latest full pool, code IN vs2) >= 140
--     clinic diastolic (latest full pool, code IN vs4) >= 90
--     home   systolic  (latest full pool, code IN vs5) >= 135
--     home   diastolic (latest full pool, code IN vs6) >= 85
--   EXCLUDE ICB_CF_HTN_61_woEX, 62_woEX, 63_woEX, 65_woEX  (this realises the
--     "no risk factor / not higher priority" intent. NOT re-derived directly per canon)
--   EXCLUDE age>=80 patients whose elderly band is below threshold (BOTH sys AND dia below):
--     clinic: age>=80 AND latest clinic SBP < 150 AND latest clinic DBP < 90
--     home:   age>=80 AND latest home   SBP < 145 AND latest home   DBP < 85
-- vs1 [COLLISION] -> pin woEX id 8c607c29-9273-b754-5056-727bbbc8d5fa (22-code combined systolic).

with base as (
    select bp.person_id, pop.age_at_least
    from {{ ref('int_ltc_lcs_cf_htn_base') }} as bp
    inner join {{ ref('int_ltc_lcs_cf_base_population') }} as pop
        on bp.person_id = pop.person_id
),

htn_61_woex as (select person_id from {{ ref('int_ltc_lcs_cf_htn_61_woEX') }}),
htn_62_woex as (select person_id from {{ ref('int_ltc_lcs_cf_htn_62_woEX') }}),
htn_63_woex as (select person_id from {{ ref('int_ltc_lcs_cf_htn_63_woEX') }}),
htn_65_woex as (select person_id from {{ ref('int_ltc_lcs_cf_htn_65_woEX') }}),

-- Code-tested latest readings feed both inclusion and the age-80 exclusions.
systolic as (
    {{ get_ltc_lcs_latest_bp_component(
        "8c607c29-9273-b754-5056-727bbbc8d5fa", "uclp_priority_group_3b_vs2", "uclp_priority_group_3b_vs5"
    ) }}
),
diastolic as (
    {{ get_ltc_lcs_latest_bp_component(
        "uclp_priority_group_3b_vs3", "uclp_priority_group_3b_vs4", "uclp_priority_group_3b_vs6"
    ) }}
)

select distinct b.person_id
from base as b
left join systolic as s on b.person_id = s.person_id
left join diastolic as d on b.person_id = d.person_id
where (
        s.clinic_value >= 140 or d.clinic_value >= 90
        or s.home_value >= 135 or d.home_value >= 85
    )
    and b.person_id not in (select person_id from htn_61_woex)
    and b.person_id not in (select person_id from htn_62_woex)
    and b.person_id not in (select person_id from htn_63_woex)
    and b.person_id not in (select person_id from htn_65_woex)
    -- 80+ elderly-band exclusion: clinic (both sys<150 AND dia<90).
    -- coalesce missing readings above the band so an incomplete BP pair does NOT match the
    -- exclusion (canon "then Latest 1 where value <" requires BOTH readings present and below).
    and not (
        b.age_at_least >= 80
        and coalesce(s.clinic_value, 9999) < 150
        and coalesce(d.clinic_value, 9999) < 90
    )
    -- 80+ elderly-band exclusion: home (both sys<145 AND dia<85)
    and not (
        b.age_at_least >= 80
        and coalesce(s.home_value, 9999) < 145
        and coalesce(d.home_value, 9999) < 85
    )
