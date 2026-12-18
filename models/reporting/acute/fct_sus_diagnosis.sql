with codes as (
    select
        'SUS_APC' as source
        , c.primarykey_id as visit_occurrence_id
        , a.sk_patient_id
        , a.spell_admission_date as start_date
        , c.episodes_id as episode_number
        , c.icd_id as code_position
        , c.code as diagnosis_code
        , c.icd_id = 1 as is_primary
    from {{ ref('stg_sus_apc_spell_episodes_clinical_coding_diagnosis_icd') }} as c
    left join {{ ref('stg_sus_apc_spell') }} as a using (primarykey_id)
    where c.code is not null

    union all

    select
        'SUS_OP' as source
        , c.primarykey_id as visit_occurrence_id
        , a.sk_patient_id
        , a.appointment_date as start_date
        , null as episode_number
        , c.icd_id as code_position
        , c.code as diagnosis_code
        , c.icd_id = 1 as is_primary
    from {{ ref('stg_sus_op_appointment_clinical_coding_diagnosis_icd') }} as c
    left join {{ ref('stg_sus_op_appointment') }} as a using (primarykey_id)
    where c.code is not null
)

select
    {{ dbt_utils.generate_surrogate_key(['source', 'visit_occurrence_id', 'episode_number', 'code_position']) }} as diagnosis_id
    , c.*
    , d.description as diagnosis_desc
    , null as snomed_code
    , null as snomed_desc
from codes as c
left join {{ ref('stg_dictionary_dbo_diagnosis') }} as d on c.diagnosis_code = d.code

union all

select
    {{ dbt_utils.generate_surrogate_key(["'SUS_ECDS'", 'c.primarykey_id', 'c.snomed_id']) }} as diagnosis_id
    , 'SUS_ECDS' as source
    , c.primarykey_id as visit_occurrence_id
    , a.sk_patient_id
    , a.attendance_arrival_date as start_date
    , null as episode_number
    , c.snomed_id as code_position
    , d.icd10_mapping as diagnosis_code
    , coalesce(c.is_primary, false) as is_primary
    , d.icd10_description as diagnosis_desc
    , c.code as snomed_code
    , coalesce(d.snomed_uk_preferred_term, s.preferred_term) as snomed_desc
from {{ ref('stg_sus_ecds_clinical_diagnoses_snomed') }} as c
left join {{ ref('stg_sus_ecds_emergency_care') }} as a using (primarykey_id)
left join {{ ecds_dictionary_by_snomed(ref('stg_dictionary_ecds_diagnosis')) }} as d on c.code = d.snomed_code
left join {{ ref('stg_dictionary_snomed_concept') }} as s on c.code = s.snomed_code
where c.code is not null
