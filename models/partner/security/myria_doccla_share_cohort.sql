{{
    config(
        database='PARTNER__MYRIA_RFL' if target.name in ['prod', 'snowflake-prod', 'ci-prod'] else 'PUBLISHED_REPORTING__PARTNER',
        schema='DOCCLA' if target.name in ['prod', 'snowflake-prod', 'ci-prod'] else 'SECURITY',
        materialized='table',
        tags=['daily']
    )
}}

-- DAR067 direct care uses Doccla's BEVC withdrawal flag. National data opt-out
-- and dim_person_secondary_use_allowed filters do not apply.
with enrolled as (
    select hx_id
    from {{ ref('stg_doccla_patient_list_share') }}
    where hx_id rlike '[0-9A-F]{2}-[0-9A-F]{3}-[0-9A-F]{3}'
    group by hx_id
    having count(*) = 1
        and max(enrolled_at)::date <= current_date()
        and max(discharged_at) is null
        and max(coalesce(opt_out_flag, true)::int) = 0
),

-- Check both directions across all registrations, before restricting to Doccla.
patients as (
    select sk_patient_id, person_id, is_confidential, is_spine_sensitive,
           is_test_patient, death_year
    from {{ ref('stg_olids_patient') }}
),

-- HxFlake retains eight hex digits. Reject different text keys with the same
-- low 32 bits, including leading-zero variants, before excluding registrations.
single_person as (
    select min(sk_patient_id) as sk_patient_id, min(person_id) as person_id
    from patients
    where try_to_number(sk_patient_id) is not null
    group by mod(try_to_number(sk_patient_id), 4294967296)
    having count(distinct sk_patient_id) = 1
        and count(distinct person_id) = 1 and count(person_id) = count(*)
        and min(iff(is_confidential = false and is_spine_sensitive = false
                    and is_test_patient = false and death_year is null, 1, 0)) = 1
),

single_key as (
    select person_id
    from patients
    group by person_id
    having count(distinct sk_patient_id) = 1 and count(sk_patient_id) = count(*)
),

linked as (
    select e.hx_id, p.sk_patient_id, p.person_id
    from enrolled e
    inner join single_person p
        on p.sk_patient_id = try_to_number(reverse(replace(e.hx_id, '-', '')), 'XXXXXXXX')::varchar
    inner join single_key k on k.person_id = p.person_id
    where not exists (
        select 1 from {{ ref('int_patient_deceased_status') }} d
        where d.sk_patient_id = p.sk_patient_id and d.is_deceased
    )
)

select
    hx_id,
    sk_patient_id,
    person_id,
    current_timestamp() as refreshed_at,
    '{{ invocation_id }}' as build_id
from linked
