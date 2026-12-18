with codes as (
    select
        c.primarykey_id
        , 'investigation' as code_type
        , c.snomed_id as code_position
        , c.code as snomed_code
        , d.snomed_uk_preferred_term
        , d.ecds_group1
    from {{ ref('stg_sus_ecds_clinical_investigations_snomed') }} as c
    left join {{ ecds_dictionary_by_snomed(ref('stg_dictionary_ecds_investigation')) }} as d on c.code = d.snomed_code
    where c.code is not null

    union all

    select
        c.primarykey_id
        , 'treatment' as code_type
        , c.snomed_id as code_position
        , c.code as snomed_code
        , d.snomed_uk_preferred_term
        , d.ecds_group1
    from {{ ref('stg_sus_ecds_clinical_treatments_snomed') }} as c
    left join {{ ecds_dictionary_by_snomed(ref('stg_dictionary_ecds_treatment')) }} as d on c.code = d.snomed_code
    where c.code is not null

    union all

    select
        c.primarykey_id
        , 'comorbidity' as code_type
        , c.comorbidities_id as code_position
        , c.code as snomed_code
        , d.snomed_uk_preferred_term
        , d.ecds_group1
    from {{ ref('stg_sus_ecds_clinical_comorbidities') }} as c
    left join {{ ecds_dictionary_by_snomed(ref('stg_dictionary_ecds_comorbidity')) }} as d on c.code = d.snomed_code
    where c.code is not null

    union all

    select
        c.primarykey_id
        , 'finding' as code_type
        , c.coded_findings_id as code_position
        , c.code as snomed_code
        , d.snomed_uk_preferred_term
        , d.ecds_group1
    from {{ ref('stg_sus_ecds_clinical_coded_findings') }} as c
    left join {{ ecds_dictionary_by_snomed(ref('stg_dictionary_ecds_codedfinding')) }} as d on c.code = d.snomed_code
    where c.code is not null
)

select
    {{ dbt_utils.generate_surrogate_key(['c.primarykey_id', 'c.code_type', 'c.code_position']) }} as clinical_code_id
    , 'SUS_ECDS' as source
    , c.primarykey_id as visit_occurrence_id
    , a.sk_patient_id
    , a.attendance_arrival_date as start_date
    , c.code_type
    , c.code_position
    , c.snomed_code
    , coalesce(c.snomed_uk_preferred_term, s.preferred_term) as snomed_desc
    , c.ecds_group1
    , c.code_position = 1 as is_primary
from codes as c
left join {{ ref('stg_sus_ecds_emergency_care') }} as a using (primarykey_id)
left join {{ ref('stg_dictionary_snomed_concept') }} as s on c.snomed_code = s.snomed_code
