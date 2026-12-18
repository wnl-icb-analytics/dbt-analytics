-- Retain the original vocabulary coverage and count each submitted code once per visit.
with codes as (
    select
        sk_patient_id, visit_occurrence_id, source, start_date
        , iff(source = 'SUS_ECDS', 'SNOMED', 'ICD10') as observation_vocabulary
        , 'diagnosis' as observation_type
        , iff(source = 'SUS_ECDS', snomed_code, diagnosis_code) as code
    from {{ ref('fct_sus_diagnosis') }}
    where source = 'SUS_ECDS' or diagnosis_code in (
        select concept_code from {{ ref('stg_common_aicentre_vocab') }} where vocabulary_id = 'ICD10'
    )

    union all

    select sk_patient_id, visit_occurrence_id, source, start_date, 'OPCS4', 'procedure', procedure_code
    from {{ ref('fct_sus_procedure') }}
    where procedure_code in (
        select replace(concept_code, '.', '')
        from {{ ref('stg_common_aicentre_vocab') }}
        where vocabulary_id = 'OPCS4'
    )

    union all

    select sk_patient_id, visit_occurrence_id, source, start_date, 'SNOMED'
        , case code_type
            when 'comorbidity' then 'comorbs'
            when 'finding' then 'findings'
            else code_type
          end
        , snomed_code
    from {{ ref('fct_sus_uec_clinical_code') }}

    union all

    select sk_patient_id, visit_occurrence_id, source, start_date, 'HRG', 'procedure', hrg_code
    from {{ ref('fct_sus_hrg') }}
    where source = 'SUS_OP'

    union all

    -- The existing APC HRG window starts on the first episode carrying each code.
    select h.sk_patient_id, h.visit_occurrence_id, h.source, e.start_date, 'HRG', 'procedure', h.hrg_code
    from {{ ref('fct_sus_hrg') }} as h
    left join {{ ref('stg_sus_apc_spell_episodes') }} as e
        on h.visit_occurrence_id = e.primarykey_id and h.episode_number = e.episodes_id
    where h.source = 'SUS_APC'
    qualify row_number() over (
        partition by h.visit_occurrence_id, h.hrg_code order by h.episode_number, h.code_position
    ) = 1
)

select
    sk_patient_id
    , visit_occurrence_id
    , case source
        when 'SUS_APC' then 'APC_SPELL'
        when 'SUS_OP' then 'OP_ATTENDANCE'
        when 'SUS_ECDS' then 'AE_ATTENDANCE'
      end as visit_occurrence_type
    , observation_vocabulary
    , observation_type
    , count(distinct code) as unique_code_count
from codes
where sk_patient_id is not null
    and start_date between dateadd(month, -12, current_date()) and current_date()
group by sk_patient_id, visit_occurrence_id, source, observation_vocabulary, observation_type
