with codes as (
    select
        'SUS_APC' as source
        , c.primarykey_id as visit_occurrence_id
        , a.sk_patient_id
        , a.spell_admission_date as start_date
        , c.episodes_id as episode_number
        , c.opcs_id as code_position
        , c.code as procedure_code
        , c.procedure_date
        , c.opcs_id = 1 as is_primary
    from {{ ref('stg_sus_apc_spell_episodes_clinical_coding_procedure_opcs') }} as c
    left join {{ ref('stg_sus_apc_spell') }} as a using (primarykey_id)
    where c.code is not null

    union all

    select
        'SUS_OP' as source
        , c.primarykey_id as visit_occurrence_id
        , a.sk_patient_id
        , a.appointment_date as start_date
        , null as episode_number
        , c.opcs_id as code_position
        , c.code as procedure_code
        , c.procedure_date
        , c.opcs_id = 1 as is_primary
    from {{ ref('stg_sus_op_appointment_clinical_coding_procedure_opcs') }} as c
    left join {{ ref('stg_sus_op_appointment') }} as a using (primarykey_id)
    where c.code is not null
)

select
    {{ dbt_utils.generate_surrogate_key(['source', 'visit_occurrence_id', 'episode_number', 'code_position']) }} as procedure_id
    , c.*
    , d.description as procedure_desc
from codes as c
left join {{ ref('stg_dictionary_dbo_procedure') }} as d on c.procedure_code = d.code
