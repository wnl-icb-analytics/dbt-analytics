{{ config(tags=['daily']) }}

-- The Snowflake views use fixed relation names. Check those names as well as
-- output, join and filter fields. Extra clinical columns are outside the share.
{% set prod = target.name in ['prod', 'snowflake-prod', 'ci-prod'] %}
{# A deferred DEV build can read unchanged inputs from the production manifest. #}
{% set inputs = [
    ('enrolment', source('doccla', 'PATIENT_LIST_SHARE'),
        'DATA_LAKE.DOCCLA', 'DATA_LAKE.DOCCLA', 'PATIENT_LIST_SHARE'),
    ('myria', ref('fct_person_myria_high_risk_patients_published'),
        'PUBLISHED_REPORTING__DIRECT_CARE.DBT_PROD', 'DEV__PUBLISHED_REPORTING__DIRECT_CARE.DBT_DEV',
        'FCT_PERSON_MYRIA_HIGH_RISK_PATIENTS_PUBLISHED'),
    ('observation', ref('stg_olids_observation'),
        'STAGING.OLIDS', 'DEV__STAGING.OLIDS', 'STG_OLIDS_OBSERVATION'),
    ('apc', ref('obt_encounter_apc'), 'REPORTING.ACUTE', 'DEV__REPORTING.ACUTE', 'OBT_ENCOUNTER_APC'),
    ('uec', ref('obt_encounter_uec'), 'REPORTING.ACUTE', 'DEV__REPORTING.ACUTE', 'OBT_ENCOUNTER_UEC'),
    ('cohort', ref('myria_doccla_share_cohort'),
        'PARTNER__MYRIA_RFL.DOCCLA', 'DEV__PUBLISHED_REPORTING__PARTNER.SECURITY', 'MYRIA_DOCCLA_SHARE_COHORT')
] %}

with expected as (
    select column1 as dataset, column2 as field_name, column3 as expected_type
    from values
        ('enrolment', 'SK_PATIENT_ID', 'TEXT'),
        ('enrolment', 'ENROLLED_AT', 'TIMESTAMP_NTZ'),
        ('enrolment', 'DISCHARGED_AT', 'TIMESTAMP_NTZ'),
        ('enrolment', 'OPT_OUT_FLAG', 'BOOLEAN'),
        ('myria', 'PATIENT_ID', 'TEXT'),
        ('myria', 'MOST_RECENT_NEL_ADMISSION_DATE', 'DATE'),
        ('myria', 'MOST_RECENT_NEL_DISCHARGE_DATE', 'DATE'),
        ('myria', 'NEL_IP_ADMISSIONS_LAST_24_MONTHS', 'NUMBER(18,0)'),
        ('myria', 'NEL_IP_ADMISSIONS_LAST_12_MONTHS', 'NUMBER(18,0)'),
        ('myria', 'NEL_IP_ADMISSIONS_LAST_6_MONTHS', 'NUMBER(18,0)'),
        ('myria', 'TOTAL_HIGH_RISK_CONDITIONS', 'NUMBER(18,0)'),
        ('myria', 'DATA_SOURCE_REFRESH_DATE', 'TIMESTAMP_LTZ'),
        ('myria', 'TABLE_REFRESH_DATE', 'TIMESTAMP_LTZ'),
        ('observation', 'SOURCE_ENTITY', 'TEXT'),
        ('observation', 'PERSON_ID', 'NUMBER(38,0)'),
        ('observation', 'CLINICAL_EFFECTIVE_DATE', 'DATE'),
        ('observation', 'RESULT_VALUE', 'FLOAT'),
        ('observation', 'RESULT_DATE', 'DATE'),
        ('observation', 'IS_PROBLEM', 'BOOLEAN'),
        ('observation', 'IS_REVIEW', 'BOOLEAN'),
        ('observation', 'PROBLEM_END_DATE', 'DATE'),
        ('observation', 'SOURCE_CODE', 'TEXT'),
        ('observation', 'SOURCE_DISPLAY', 'TEXT'),
        ('observation', 'DATE_RECORDED', 'TIMESTAMP_NTZ'),
        ('observation', 'IS_CONFIDENTIAL', 'BOOLEAN'),
        ('observation', 'MAPPED_CONCEPT_CODE', 'TEXT'),
        ('observation', 'MAPPED_CONCEPT_DISPLAY', 'TEXT'),
        ('observation', 'RESULT_UNIT_CODE', 'TEXT'),
        ('observation', 'RESULT_UNIT_DISPLAY', 'TEXT'),
        ('apc', 'SK_PATIENT_ID', 'TEXT'),
        ('apc', 'ORGANISATION_NAME', 'TEXT'),
        ('apc', 'SITE_NAME', 'TEXT'),
        ('apc', 'START_DATE', 'DATE'),
        ('apc', 'END_DATE', 'DATE'),
        ('apc', 'ADMISSION_METHOD_NAME', 'TEXT'),
        ('apc', 'ADMISSION_METHOD_GROUP', 'TEXT'),
        ('apc', 'PRIMARY_DIAGNOSIS_CODE', 'TEXT'),
        ('apc', 'SECONDARY_DIAGNOSIS_CODE', 'TEXT'),
        ('apc', 'MAIN_SPECIALTY_NAME', 'TEXT'),
        ('apc', 'DISCHARGE_DESTINATION_NAME', 'TEXT'),
        ('apc', 'DISCHARGE_METHOD_NAME', 'TEXT'),
        ('uec', 'SK_PATIENT_ID', 'TEXT'),
        ('uec', 'ORGANISATION_NAME', 'TEXT'),
        ('uec', 'SITE_NAME', 'TEXT'),
        ('uec', 'DEPARTMENT_TYPE_DESC', 'TEXT'),
        ('uec', 'START_DATE', 'DATE'),
        ('uec', 'END_DATE', 'DATE'),
        ('uec', 'CHIEF_COMPLAINT_CODE', 'TEXT'),
        ('uec', 'CHIEF_COMPLAINT_DESC', 'TEXT'),
        ('uec', 'ACUITY_DESC', 'TEXT'),
        ('uec', 'PRIMARY_DIAGNOSIS_CODE_SNOMED', 'TEXT'),
        ('uec', 'PRIMARY_DIAGNOSIS_DESC_SNOMED', 'TEXT'),
        ('uec', 'PRIMARY_DIAGNOSIS_CODE_ICD10', 'TEXT'),
        ('uec', 'PRIMARY_DIAGNOSIS_DESC_ICD10', 'TEXT'),
        ('uec', 'DISCHARGE_DESTINATION_DESC', 'TEXT'),
        ('uec', 'DISCHARGE_STATUS_DESC', 'TEXT'),
        ('uec', 'DISCHARGE_FOLLOW_UP_DESC', 'TEXT'),
        ('cohort', 'HX_ID', 'TEXT'),
        ('cohort', 'SK_PATIENT_ID', 'TEXT'),
        ('cohort', 'PERSON_ID', 'NUMBER(38,0)'),
        ('cohort', 'REFRESHED_AT', 'TIMESTAMP_LTZ'),
        ('cohort', 'BUILD_ID', 'TEXT')
),

actual as (
    {% for dataset, relation, prod_path, dev_path, identifier in inputs %}
    {% set path = relation.database | trim('"') | upper ~ '.' ~ relation.schema | trim('"') | upper %}
    {% set expected_path = prod_path if prod or (flags.DEFER and path == prod_path) else dev_path %}
    {% if execute and (path != expected_path or relation.identifier | trim('"') | upper != identifier) %}
        {{ exceptions.raise_compiler_error('Doccla expects ' ~ expected_path ~ '.' ~ identifier ~ ', found ' ~ relation) }}
    {% endif %}
    select
        '{{ dataset }}' as dataset,
        column_name as field_name,
        case when data_type = 'NUMBER'
             then data_type || '(' || numeric_precision || ',' || numeric_scale || ')'
             else data_type end as actual_type
    from {{ relation.database }}.information_schema.columns
    where table_schema = '{{ relation.schema | trim('"') | upper }}' and table_name = '{{ identifier }}'
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
)

select dataset, field_name, e.expected_type, a.actual_type
from expected e
full outer join actual a using (dataset, field_name)
where (e.expected_type is not null or dataset = 'cohort')
  and e.expected_type is distinct from a.actual_type
