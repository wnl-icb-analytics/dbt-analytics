{{
    config(
        cluster_by=['sk_patient_id']
    )
}}

select
    encounter.visit_occurrence_id
    , encounter.sk_patient_id::varchar as sk_patient_id
    , source
    , local_patient_identifier
    , organisation_id
    , organisation_name
    , site_id
    , site_name
    , start_date
    , start_time
    , end_date
    , end_time
    , decided_to_admit_date
    , discharge_ready_date
    , estimated_discharge_date
    , has_estimated_discharge_date
    , estimated_discharge_date_method
    , is_open_spell
    , length_of_stay_days as duration
    , duration_to_date
    , unadjusted_length_of_stay_days
    , excess_bed_days
    , admission_administrative_category_code
    , admission_administrative_category_name
    , admission_method_code as spell_admission_method
    , admission_method_name
    , admission_method_group
    , admission_patient_classification
    , pod
    , primary_diagnosis_code_icd10 as primary_diagnosis_code
    , secondary_diagnosis_code
    , primary_procedure_code as primary_treatment
    , main_specialty_code
    , main_specialty_name
    , main_specialty_category
    , treatment_function_code
    , treatment_function_code_desc
    , commissioner_code_at_event
    , commissioner_name_at_event
    , commissioner_source_at_event
    , hrg_code
    , core_hrg_desc
    , core_hrg_chapter
    , core_hrg_chapter_desc
    , iff(is_specialised_commissioning, 'Y', 'N') as spec_comm_flag
    , spec_comm_code
    , spec_comm_desc
    , pss_service_line_code
    , pss_service_line_desc
    , spell.legacy_admission_type as type
    , cost
    , age_at_event
    , gender_at_event
    , gender_desc_at_event
    , ethnicity_at_event
    , ethnicity_desc_at_event
    , postcode_district_at_event
    , lsoa_11_at_event
    , lsoa_21_at_event
    , lad_at_event
    , imd_at_event
    , reg_practice_at_event
    , reg_practice_pcn_name_latest
    , reg_practice_neighbourhood_name_latest
    , reg_practice_health_borough_name_latest
    , visit_occurrence_type
    , discharge_destination_code
    , discharge_destination_desc as discharge_destination_name
    , discharge_method_code
    , discharge_method_name
    , critical_care_days_for_length_of_stay
from {{ ref('obt_encounter_apc') }} as encounter
left join (
    select
        primarykey_id
        , iff(
            spell_admission_admission_sub_type = 'NON',
            spell_admission_admission_type,
            spell_admission_admission_sub_type
        ) as legacy_admission_type
    from {{ ref('stg_sus_apc_spell') }}
) as spell
    on encounter.visit_occurrence_id = spell.primarykey_id
