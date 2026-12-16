with specialty_filters as (
    select visit_occurrence_id
    from {{ ref('fct_sus_hrg') }}
    where source = 'SUS_OP' and hrg_code in ('LA08E', 'LE01A', 'LE01B', 'LE02A', 'LE02B')

    union all

    select visit_occurrence_id
    from {{ ref('fct_sus_procedure') }}
    where source = 'SUS_OP' and procedure_code like 'X40%'
        and procedure_code in (
            select replace(concept_code, '.', '')
            from {{ ref('stg_common_aicentre_vocab') }}
            where vocabulary_id = 'OPCS4'
        )
),

dialysis_encounters as (
    select distinct visit_occurrence_id
    from specialty_filters
)

select 
    e.visit_occurrence_id
    , e.start_date
    , e.organisation_id
    , e.organisation_name
    , e.main_specialty_code
    , e.main_specialty_name
    , e.treatment_function_code
    , e.treatment_function_code_desc
    , e.core_hrg_code
    , e.core_hrg_desc
    , e.core_hrg_chapter_desc
from {{ ref('int_sus_op_appointment')}} e
inner join dialysis_encounters m 
    on e.visit_occurrence_id = m.visit_occurrence_id