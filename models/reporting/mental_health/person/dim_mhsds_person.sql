{#
    One row per MHSDS person. Each attribute takes its latest known value across all
    providers and periods, so a later "not known" or "not stated" submission does not
    hide an earlier recorded value. Codes 99/Z (ethnicity) and X/Z (gender) mean not
    known or not stated. Ages outside 0-120 are treated as invalid.
#}
{% set latest_first = "over (partition by person_id order by reporting_period_end_date desc, source_file_received_at desc nulls last, submission_id desc, source_row_id desc)" %}

with provider_periods as (
    select
        *
        , ethnicity_2001_description is not null
            and ethnicity_2001_code not in ('99', 'Z') as is_known_ethnicity
        , gender_identity_description is not null
            and gender_identity_code not in ('X', 'Z') as is_known_gender_identity
        , gender_same_at_birth_description is not null
            and gender_same_at_birth_code not in ('X', 'Z') as is_known_gender_same_at_birth
        , legacy_person_stated_gender_description is not null
            and legacy_person_stated_gender_code != 'X' as is_known_legacy_gender
        , source_age_at_period_end between 0 and 120 as is_valid_age
    from {{ ref('dim_mhsds_person_provider_period_mhs001') }}
)

, latest_values as (
    select
        person_id
        , first_value(provider_organisation_code) {{ latest_first }} as latest_provider_organisation_code
        , first_value(provider_organisation_name) {{ latest_first }} as latest_provider_organisation_name
        , first_value(iff(is_known_ethnicity, object_construct(
            'code', ethnicity_2001_code
            , 'description', ethnicity_2001_description
            , 'broad_group', ethnicity_2001_broad_group
        ), null)) ignore nulls {{ latest_first }} as ethnicity
        , first_value(iff(is_known_gender_identity, object_construct(
            'code', gender_identity_code, 'description', gender_identity_description
        ), null)) ignore nulls {{ latest_first }} as gender_identity
        , first_value(iff(is_known_gender_same_at_birth, object_construct(
            'code', gender_same_at_birth_code, 'description', gender_same_at_birth_description
        ), null)) ignore nulls {{ latest_first }} as gender_same_at_birth
        , first_value(iff(is_known_legacy_gender, object_construct(
            'code', legacy_person_stated_gender_code, 'description', legacy_person_stated_gender_description
        ), null)) ignore nulls {{ latest_first }} as legacy_gender
        , first_value(iff(is_valid_age, object_construct(
            'age', source_age_at_period_end, 'period_end', reporting_period_end_date
        ), null)) ignore nulls {{ latest_first }} as age
        , first_value(iff(residence_lsoa_2021 is not null, object_construct(
            'lsoa', residence_lsoa_2021
            , 'imd_decile', residence_imd_2025_decile
            , 'period_end', reporting_period_end_date
        ), null)) ignore nulls {{ latest_first }} as residence_2021
        , first_value(iff(residence_lsoa_2011 is not null, object_construct(
            'lsoa', residence_lsoa_2011, 'imd_decile', residence_imd_2019_decile
        ), null)) ignore nulls {{ latest_first }} as residence_2011
        , first_value(residence_local_authority_code) ignore nulls {{ latest_first }}
            as residence_local_authority_code
        , first_value(iff(residence_sub_icb_code is not null, object_construct(
            'icb_code', residence_icb_code
            , 'icb_name', residence_icb_name
            , 'sub_icb_code', residence_sub_icb_code
            , 'sub_icb_name', residence_sub_icb_name
        ), null)) ignore nulls {{ latest_first }} as residence_commissioner
        , first_value(iff(registration_sub_icb_code is not null, object_construct(
            'icb_code', registration_icb_code
            , 'icb_name', registration_icb_name
            , 'sub_icb_code', registration_sub_icb_code
            , 'sub_icb_name', registration_sub_icb_name
        ), null)) ignore nulls {{ latest_first }} as registration_commissioner
        , min(reporting_period_end_date) over (partition by person_id) as first_demographic_period_end_date
        , max(reporting_period_end_date) over (partition by person_id) as last_demographic_period_end_date
        , count(distinct provider_organisation_code) over (partition by person_id) as n_demographic_providers
        , count(distinct iff(is_known_ethnicity, ethnicity_2001_code, null)) over (partition by person_id)
            > 1 as has_conflicting_ethnicity_records
        , count(distinct iff(is_known_gender_identity, gender_identity_code, null)) over (partition by person_id)
            > 1 as has_conflicting_gender_identity_records
    from provider_periods
    qualify row_number() {{ latest_first }} = 1
)

, death_dates as (
    -- Latest submitted death date; MHS001 rows without one do not clear an earlier date.
    select
        person_id
        , pers_death_date::date as death_date
    from {{ ref('stg_mhsds_mpi_history') }}
    where person_id is not null
        and pers_death_date is not null
    qualify row_number() over (
        partition by person_id
        order by reporting_period_end_date desc, effective_from desc nulls last,
            uniq_submission_id desc, mhs001_uniq_id desc
    ) = 1
)

, people as (
    select distinct person_id
    from {{ ref('int_mhsds_person_evidence') }}
)

select
    p.person_id
    , b.sk_patient_id
    , l.person_id is not null as has_demographic_record
    , l.ethnicity:code::varchar as ethnicity_2001_code
    , l.ethnicity:description::varchar as ethnicity_2001_description
    , l.ethnicity:broad_group::varchar as ethnicity_2001_broad_group
    , l.gender_identity:code::varchar as gender_identity_code
    , l.gender_identity:description::varchar as gender_identity_description
    , l.gender_same_at_birth:code::varchar as gender_same_at_birth_code
    , l.gender_same_at_birth:description::varchar as gender_same_at_birth_description
    , l.legacy_gender:code::varchar as legacy_person_stated_gender_code
    , l.legacy_gender:description::varchar as legacy_person_stated_gender_description
    , l.age:age::number as recorded_age
    , l.age:period_end::date as recorded_age_period_end_date
    , d.death_date
    , l.residence_2021:lsoa::varchar as residence_lsoa_2021
    , l.residence_2021:imd_decile::number as residence_imd_2025_decile
    , l.residence_2021:period_end::date as residence_lsoa_2021_recorded_period_end_date
    , l.residence_2011:lsoa::varchar as residence_lsoa_2011
    , l.residence_2011:imd_decile::number as residence_imd_2019_decile
    , l.residence_local_authority_code
    , l.residence_commissioner:icb_code::varchar as residence_icb_code
    , l.residence_commissioner:icb_name::varchar as residence_icb_name
    , l.residence_commissioner:sub_icb_code::varchar as residence_sub_icb_code
    , l.residence_commissioner:sub_icb_name::varchar as residence_sub_icb_name
    , l.registration_commissioner:icb_code::varchar as registration_icb_code
    , l.registration_commissioner:icb_name::varchar as registration_icb_name
    , l.registration_commissioner:sub_icb_code::varchar as registration_sub_icb_code
    , l.registration_commissioner:sub_icb_name::varchar as registration_sub_icb_name
    , l.latest_provider_organisation_code
    , l.latest_provider_organisation_name
    , l.n_demographic_providers
    , l.first_demographic_period_end_date
    , l.last_demographic_period_end_date
    , coalesce(l.has_conflicting_ethnicity_records, false) as has_conflicting_ethnicity_records
    , coalesce(l.has_conflicting_gender_identity_records, false) as has_conflicting_gender_identity_records
from people as p
left join latest_values as l on p.person_id = l.person_id
left join death_dates as d on p.person_id = d.person_id
left join {{ ref('stg_mhsds_bridging') }} as b on p.person_id = b.person_id
