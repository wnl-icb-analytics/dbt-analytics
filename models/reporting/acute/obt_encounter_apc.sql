{{
    config(
        materialized='table'
    )
}}

select
    visit_occurrence_id
    , sk_patient_id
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
    , length_of_stay_days
    , duration_to_date
    , unadjusted_length_of_stay_days
    , excess_bed_days
    , admission_administrative_category_code
    , admission_administrative_category_name
    , admission_method_code
    , admission_method_name
    , admission_method_group
    , admission_patient_classification
    , pod
    , primary_diagnosis_code_icd10
    -- The Doccla share reads these two legacy names from the reporting table.
    , primary_diagnosis_code_icd10 as primary_diagnosis_code
    , primary_diagnosis_desc
    , secondary_diagnosis_code
    , primary_procedure_code
    , primary_procedure_desc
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
    , is_specialised_commissioning
    , spec_comm_code
    , spec_comm_desc
    , pss_service_line_code
    , pss_service_line_desc
    , cost
    , financial_year
    , financial_month
    , financial_month_name
    , week_end_date
    , discharge_financial_year
    , discharge_financial_month
    , provider_reference_number
    , residence_area_code_at_event
    , residence_area_name_at_event
    , applicable_costing_period
    , national_tariff_exclusion_code
    , is_national_tariff_excluded
    , national_tariff
    , residence_imd_2025_decile
    , residence_health_borough_name_at_event
    , admission_source_code
    , admission_source_desc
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
    , practice.pcn_name as reg_practice_pcn_name_latest
    , practice.neighbourhood_name as reg_practice_neighbourhood_name_latest
    , practice.health_borough_name as reg_practice_health_borough_name_latest
    , visit_occurrence_type
    , discharge_destination_code
    , discharge_destination_name as discharge_destination_desc
    , discharge_destination_name
    , discharge_method_code
    , discharge_method_name
    , critical_care_days_for_length_of_stay
from {{ ref('int_sus_apc_encounter') }} as encounter
left join {{ ref('practice_wnl_all') }} as practice
    on encounter.reg_practice_at_event = practice.practice_code
