-- Only aggregate counts can appear in test output.
with cohort as (
    select hx_id, sk_patient_id, person_id, refreshed_at, build_id
    from {{ ref('myria_doccla_share_cohort') }}
)
select count(*) as cohort_size
from cohort
having count(*) <> count(distinct hx_id)
    or count(*) <> count(distinct sk_patient_id)
    or count(*) <> count(distinct person_id)
    or count(*) <> count(refreshed_at)
    or count(*) <> count(build_id)
    or count_if(hx_id <> {{ hxflake_pseudo_generation('sk_patient_id') }}) > 0
