{{ config(tags=['reconciliation']) }}
with expected as (
    select 'diagnosis' as observation_type, count(*) as source_records
    from {{ ref('stg_sus_ecds_clinical_diagnoses_snomed') }}
    where code is not null

    union all

    select 'investigation', count(*)
    from {{ ref('stg_sus_ecds_clinical_investigations_snomed') }}
    where code is not null

    union all

    select 'treatment', count(*)
    from {{ ref('stg_sus_ecds_clinical_treatments_snomed') }}
    where code is not null

    union all

    select 'comorbidity', count(*)
    from {{ ref('stg_sus_ecds_clinical_comorbidities') }}
    where code is not null

    union all

    select 'finding', count(*)
    from {{ ref('stg_sus_ecds_clinical_coded_findings') }}
    where code is not null
),

actual as (
    select 'diagnosis' as observation_type, count(*) as model_records
    from {{ ref('fct_sus_diagnosis') }}
    where source = 'SUS_ECDS'

    union all

    select code_type, count(*)
    from {{ ref('fct_sus_uec_clinical_code') }}
    group by code_type
)

select
    coalesce(e.observation_type, a.observation_type) as observation_type
    , e.source_records
    , a.model_records
from expected as e
full outer join actual as a using (observation_type)
where not equal_null(e.source_records, a.model_records)
