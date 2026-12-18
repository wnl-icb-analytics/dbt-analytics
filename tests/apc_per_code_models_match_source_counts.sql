{{ config(tags=['reconciliation']) }}
with expected as (
    select 'diagnosis' as observation_type, count(*) as source_records
    from {{ ref('stg_sus_apc_spell_episodes_clinical_coding_diagnosis_icd') }}
    where code is not null

    union all

    select 'procedure', count(*)
    from {{ ref('stg_sus_apc_spell_episodes_clinical_coding_procedure_opcs') }}
    where code is not null

    union all

    select 'hrg', count(*)
    from (
        select commissioning_grouping_core_hrg as code
        from {{ ref('stg_sus_apc_spell_episodes') }}
        union all
        select code
        from {{ ref('stg_sus_apc_spell_episodes_commissioning_grouping_unbundled_hrg') }}
    )
    where code is not null
),

actual as (
    select 'diagnosis' as observation_type, count(*) as model_records
    from {{ ref('fct_sus_diagnosis') }}
    where source = 'SUS_APC'

    union all

    select 'procedure', count(*)
    from {{ ref('fct_sus_procedure') }}
    where source = 'SUS_APC'

    union all

    select 'hrg', count(*)
    from {{ ref('fct_sus_hrg') }}
    where source = 'SUS_APC'
)

select
    coalesce(e.observation_type, a.observation_type) as observation_type
    , e.source_records
    , a.model_records
from expected as e
full outer join actual as a using (observation_type)
where not equal_null(e.source_records, a.model_records)
