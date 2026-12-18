with apc_codes as (
    select
        primarykey_id
        , episodes_id
        , 0 as code_position
        , commissioning_grouping_core_hrg as hrg_code
    from {{ ref('stg_sus_apc_spell_episodes') }}
    where commissioning_grouping_core_hrg is not null

    union all

    select primarykey_id, episodes_id, unbundled_hrg_id, code
    from {{ ref('stg_sus_apc_spell_episodes_commissioning_grouping_unbundled_hrg') }}
    where code is not null
),

codes as (
    select
        'SUS_APC' as source
        , c.primarykey_id as visit_occurrence_id
        , a.sk_patient_id
        , a.spell_admission_date as start_date
        , c.episodes_id as episode_number
        , c.code_position
        , c.hrg_code
    from apc_codes as c
    left join {{ ref('stg_sus_apc_spell') }} as a using (primarykey_id)

    union all

    select
        'SUS_OP', primarykey_id, sk_patient_id, appointment_date, null, 0
        , appointment_commissioning_grouping_core_hrg
    from {{ ref('stg_sus_op_appointment') }}
    where appointment_commissioning_grouping_core_hrg is not null

    union all

    select
        'SUS_OP', c.primarykey_id, a.sk_patient_id, a.appointment_date, null
        , c.unbundled_hrg_id, c.code
    from {{ ref('stg_sus_op_appointment_commissioning_grouping_unbundled_hrg') }} as c
    left join {{ ref('stg_sus_op_appointment') }} as a using (primarykey_id)
    where c.code is not null
)

select
    {{ dbt_utils.generate_surrogate_key(['source', 'visit_occurrence_id', 'episode_number', 'code_position']) }} as hrg_id
    , c.*
    , d.hrg_description as hrg_desc
    , d.hrg_chapter
    , d.hrg_subchapter
    , iff(c.code_position = 0, 'core', 'unbundled') as hrg_type
    , c.code_position = 0 as is_primary
from codes as c
left join {{ ref('stg_dictionary_dbo_hrg') }} as d on c.hrg_code = d.hrg_code
