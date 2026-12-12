{#
    One row per MHSDS person. Each attribute takes its latest known value across all
    providers and periods, so a later "not known" or "not stated" submission does not
    hide an earlier recorded value. Known means the code matches the Data Dictionary
    list and is not 99/Z (ethnicity) or X/Z (gender). When nothing known was recorded,
    the latest recorded code is kept so "not stated" stays distinct from no record.
    Ages outside 0-120 are invalid. Residence fields come together from one record.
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
        , iff(ethnicity_2001_code is not null, object_construct(
            'code', ethnicity_2001_code
            , 'description', ethnicity_2001_description
            , 'broad_group', ethnicity_2001_broad_group
        ), null) as ethnicity
        , iff(gender_identity_code is not null, object_construct(
            'code', gender_identity_code, 'description', gender_identity_description
        ), null) as gender_identity
        , iff(gender_same_at_birth_code is not null, object_construct(
            'code', gender_same_at_birth_code, 'description', gender_same_at_birth_description
        ), null) as gender_same_at_birth
        , iff(legacy_person_stated_gender_code is not null, object_construct(
            'code', legacy_person_stated_gender_code, 'description', legacy_person_stated_gender_description
        ), null) as legacy_gender
        , source_age_at_period_end between 0 and 120 as is_valid_age
        , coalesce(residence_lsoa_2021, residence_local_authority_code, residence_icb_code, residence_sub_icb_code)
            is not null as has_residence
    from {{ ref('dim_mhsds_person_provider_period_mhs001') }}
)

, latest_values as (
    select
        person_id
        , provider_organisation_code as latest_provider_organisation_code
        , provider_organisation_name as latest_provider_organisation_name
        , coalesce(
            first_value(iff(is_known_ethnicity, ethnicity, null)) ignore nulls {{ latest_first }}
            , first_value(ethnicity) ignore nulls {{ latest_first }}
        ) as ethnicity
        , coalesce(
            first_value(iff(is_known_gender_identity, gender_identity, null)) ignore nulls {{ latest_first }}
            , first_value(gender_identity) ignore nulls {{ latest_first }}
        ) as gender_identity
        , coalesce(
            first_value(iff(is_known_gender_same_at_birth, gender_same_at_birth, null)) ignore nulls {{ latest_first }}
            , first_value(gender_same_at_birth) ignore nulls {{ latest_first }}
        ) as gender_same_at_birth
        , coalesce(
            first_value(iff(is_known_legacy_gender, legacy_gender, null)) ignore nulls {{ latest_first }}
            , first_value(legacy_gender) ignore nulls {{ latest_first }}
        ) as legacy_gender
        , first_value(iff(is_valid_age, object_construct(
            'age', source_age_at_period_end, 'period_end', reporting_period_end_date
        ), null)) ignore nulls {{ latest_first }} as age
        , first_value(iff(has_residence, object_construct(
            'lsoa_2021', residence_lsoa_2021
            , 'imd_2025_decile', residence_imd_2025_decile
            , 'local_authority_code', residence_local_authority_code
            , 'icb_code', residence_icb_code
            , 'icb_name', residence_icb_name
            , 'sub_icb_code', residence_sub_icb_code
            , 'sub_icb_name', residence_sub_icb_name
            , 'period_end', reporting_period_end_date
        ), null)) ignore nulls {{ latest_first }} as residence
        , first_value(iff(residence_lsoa_2011 is not null, object_construct(
            'lsoa', residence_lsoa_2011
            , 'imd_decile', residence_imd_2019_decile
            , 'period_end', reporting_period_end_date
        ), null)) ignore nulls {{ latest_first }} as residence_2011
        , first_value(iff(registration_sub_icb_code is not null, object_construct(
            'icb_code', registration_icb_code
            , 'icb_name', registration_icb_name
            , 'sub_icb_code', registration_sub_icb_code
            , 'sub_icb_name', registration_sub_icb_name
        ), null)) ignore nulls {{ latest_first }} as registration
        , first_value(person_death_date) ignore nulls {{ latest_first }} as person_death_date
    from provider_periods
    qualify row_number() {{ latest_first }} = 1
)

, history as (
    select
        person_id
        , min(reporting_period_end_date) as first_demographic_period_end_date
        , max(reporting_period_end_date) as last_demographic_period_end_date
        , count(distinct provider_organisation_code) as n_demographic_providers
        , count(distinct iff(is_known_ethnicity, ethnicity_2001_code, null)) > 1
            as has_conflicting_ethnicity_records
        , count(distinct iff(is_known_gender_identity, gender_identity_code, null)) > 1
            as has_conflicting_gender_identity_records
        , count(distinct person_death_date) > 1 as has_conflicting_death_dates
    from provider_periods
    group by person_id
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
    , l.person_death_date
    , l.residence:lsoa_2021::varchar as residence_lsoa_2021
    , l.residence:imd_2025_decile::number as residence_imd_2025_decile
    , l.residence:local_authority_code::varchar as residence_local_authority_code
    , l.residence:icb_code::varchar as residence_icb_code
    , l.residence:icb_name::varchar as residence_icb_name
    , l.residence:sub_icb_code::varchar as residence_sub_icb_code
    , l.residence:sub_icb_name::varchar as residence_sub_icb_name
    , l.residence:period_end::date as residence_recorded_period_end_date
    , l.residence_2011:lsoa::varchar as residence_lsoa_2011
    , l.residence_2011:imd_decile::number as residence_imd_2019_decile
    , l.residence_2011:period_end::date as residence_lsoa_2011_recorded_period_end_date
    , l.registration:icb_code::varchar as registration_icb_code
    , l.registration:icb_name::varchar as registration_icb_name
    , l.registration:sub_icb_code::varchar as registration_sub_icb_code
    , l.registration:sub_icb_name::varchar as registration_sub_icb_name
    , l.latest_provider_organisation_code
    , l.latest_provider_organisation_name
    , h.n_demographic_providers
    , h.first_demographic_period_end_date
    , h.last_demographic_period_end_date
    , h.has_conflicting_ethnicity_records
    , h.has_conflicting_gender_identity_records
    , h.has_conflicting_death_dates
from people as p
left join latest_values as l on p.person_id = l.person_id
left join history as h on p.person_id = h.person_id
left join {{ ref('stg_mhsds_bridging') }} as b on p.person_id = b.person_id
