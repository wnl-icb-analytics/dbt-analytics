-- SET VARIABLES
-- All respiratory related codes << 50043002
{% 
    set snomed_diagnosis_list = dbt_utils.get_column_values(
        ref('stg_reference_combined_codesets'),
        'code',
        where="cluster_id = 'TOT_RESP_COND'"
    ) 
%}

-- entire respiratory chapter
{% set icd10_prefix_list = ['J'] %}

-- all adult and respiratory hrg codes
{% set hrg_prefix_list = ['DZ', 'PD'] %}

-- specific procedures
{% set OPCS4_prefix_list = ['E49', 'E63.4', 'E65', 'E25', 'E36', 'E85'] %}
-- remove invasive ventilation?

-- all respiratory
{% set specialty_list = ['340'] %}


with ae_attendance_summary as (
    select visit_occurrence_id
    from {{ ref('int_sus_uec_encounter') }}
    where 
        -- respiratory chief complaint
        chief_complaint_ecds_group1 = 'Airway / breathing' 
        or
        -- respiratory primary diagnosis
        (
            {% for prefix in icd10_prefix_list %}
                startswith(primary_diagnosis_code_icd10, '{{ prefix }}')
                {% if not loop.last %} or {% endif %}
            {% endfor %}
        ) 
        -- respiratory primary diagnosis snomed
        or 
         primary_diagnosis_code_snomed in {{ to_sql_list(snomed_diagnosis_list) }}
        -- respiratory procedure / investigation snomed?
),


additional_diagnoses as (
    select visit_occurrence_id
    from {{ ref('fct_sus_diagnosis') }}
    where source in ('SUS_OP', 'SUS_ECDS')
        and (
            {% for prefix in icd10_prefix_list %}
                startswith(diagnosis_code, '{{ prefix }}')
                or
            {% endfor %}
            snomed_code in {{ to_sql_list(snomed_diagnosis_list) }}
        )
),

admitted_spells_summary as (
    select visit_occurrence_id
    from {{ ref('int_sus_apc_encounter') }}
    where (
            {% for prefix in icd10_prefix_list %}
                startswith(primary_diagnosis_code_icd10, '{{ prefix }}')
                {% if not loop.last %} or {% endif %}
            {% endfor %}
        ) 
      or LEFT(hrg_code, 2) IN {{ to_sql_list(hrg_prefix_list) }} -- consider switching to core_hrg_chapter = D if want more broad
),

procedures as (
    select visit_occurrence_id
    from {{ ref('fct_sus_procedure') }}
    where (
            {% for prefix in OPCS4_prefix_list %}
                startswith(procedure_code, '{{ prefix }}')
                {% if not loop.last %} or {% endif %}
            {% endfor %}
        ) ),

admitted_procedure_hrg as (
    select visit_occurrence_id
    from {{ ref('fct_sus_hrg') }}
    where source = 'SUS_APC' and left(hrg_code, 2) IN {{ to_sql_list(hrg_prefix_list) }}
),


-- Outpatient
-- Notable exclusion: respiratory infections (J1*, J2*, B97.4)
outpatient_appts_summary as (
    select visit_occurrence_id
    from {{ ref('int_sus_op_appointment') }}
    where main_specialty_code IN {{ to_sql_list(specialty_list) }}
      or treatment_function_code IN {{ to_sql_list(specialty_list) }}
      or (
            {% for prefix in icd10_prefix_list %}
                startswith(primary_diagnosis_code, '{{ prefix }}')
                {% if not loop.last %} or {% endif %}
            {% endfor %}
        ) 
    or LEFT(core_hrg_code, 2) IN {{ to_sql_list(hrg_prefix_list) }}
),

inclusion_list as (
    select visit_occurrence_id from ae_attendance_summary
    union all
    select visit_occurrence_id from additional_diagnoses
    union all
    select visit_occurrence_id from admitted_spells_summary
    union all
    select visit_occurrence_id from procedures
    union all
    select visit_occurrence_id from admitted_procedure_hrg
    union all
    select visit_occurrence_id from outpatient_appts_summary
),

primary_codes as (
    select
        visit_occurrence_id, sk_patient_id, start_date
        , chief_complaint_code as primary_complaint
        , primary_diagnosis_code_icd10 as primary_diagnosis_icd10
        , primary_diagnosis_code_snomed as primary_diagnosis_snomed
        , primary_treatment as primary_treatment_snomed
        , primary_investigation as primary_investigation_snomed
        , null as primary_procedure_opcs4
        , hrg_code as core_hrg
        , main_specialty_code as main_specialty
        , null as treatment_function
        , source
    from {{ ref('int_sus_uec_encounter') }}

    union all

    select visit_occurrence_id, sk_patient_id, start_date, null
        , {{ clean_icd10_code('primary_diagnosis_code_icd10') }}, null, null, null
        , primary_procedure_code, hrg_code, main_specialty_code, treatment_function_code, source
    from {{ ref('int_sus_apc_encounter') }}

    union all

    select visit_occurrence_id, sk_patient_id, start_date, null
        , {{ clean_icd10_code('primary_diagnosis_code') }}, null, null, null
        , primary_procedure_code, core_hrg_code, main_specialty_code, treatment_function_code, source
    from {{ ref('int_sus_op_appointment') }}
)

select *, true as respiratory_encounter
from primary_codes
where visit_occurrence_id in (select visit_occurrence_id from inclusion_list)
