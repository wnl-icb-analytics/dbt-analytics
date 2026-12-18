{{ config(tags=['reconciliation']) }}
with expected as (
    select 'appointment' as record_type, count(*) as source_records
    from {{ ref('stg_sus_op_appointment') }}

    union all

    select 'diagnosis', count(*)
    from {{ ref('stg_sus_op_appointment_clinical_coding_diagnosis_icd') }}
    where code is not null

    union all

    select 'procedure', count(*)
    from {{ ref('stg_sus_op_appointment_clinical_coding_procedure_opcs') }}
    where code is not null

    union all

    select 'hrg', count(*)
    from (
        select primarykey_id, unbundled_hrg_id as problem_order, code
        from {{ ref('stg_sus_op_appointment_commissioning_grouping_unbundled_hrg') }}
        where code is not null

        union all

        select
            primarykey_id,
            0::number as problem_order,
            appointment_commissioning_grouping_core_hrg as code
        from {{ ref('stg_sus_op_appointment') }}
        where appointment_commissioning_grouping_core_hrg is not null
    )
),

actual as (
    select 'appointment' as record_type, count(*) as model_records
    from {{ ref('int_sus_op_appointment') }}

    union all

    select 'diagnosis', count(*)
    from {{ ref('fct_sus_diagnosis') }}
    where source = 'SUS_OP'

    union all

    select 'procedure', count(*)
    from {{ ref('fct_sus_procedure') }}
    where source = 'SUS_OP'

    union all

    select 'hrg', count(*)
    from {{ ref('fct_sus_hrg') }}
    where source = 'SUS_OP'
)

select
    coalesce(e.record_type, a.record_type) as record_type,
    e.source_records,
    a.model_records
from expected as e
full outer join actual as a using (record_type)
where not equal_null(e.source_records, a.model_records)
