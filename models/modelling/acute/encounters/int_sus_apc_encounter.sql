/*
Inpatient encounters from SUS

Clinical Purpose:
- Establishing use of inpatient services
- Understanding patient service preference
- Care coordination management across providers

One row per staged spell, including open spells. No additional date or patient-status filter.

*/
with ethnicity_codes as (
    select distinct bk_ethnicity_code, ethnicity_desc
    from {{ref('stg_dictionary_dbo_ethnicity')}}
    where ethnicity_code_type = 'Current' or bk_ethnicity_code = '99'
    ),
gender_codes as (
    select distinct gender_code, gender
    from {{ref('stg_dictionary_dbo_gender')}}
    ),
    lsoa_imd_2025 as (
        select
            bridge.old_lsoa_code,
            case
                when count(*) = count(imd.index_of_multiple_deprivation_decile)
                    and count(distinct imd.index_of_multiple_deprivation_decile) = 1
                    then min(imd.index_of_multiple_deprivation_decile)
            end as unambiguous_imd_2025_decile
        from {{ ref('stg_ukhfd_old_lsoa_to_new_lsoa_map') }} as bridge
        left join {{ ref('stg_reference_imd2025') }} as imd
            on bridge.new_lsoa_code = imd.lsoa_code_2021
        group by bridge.old_lsoa_code
    ),
    lsoa_health_borough as (
        select
            bridge.old_lsoa_code,
            case
                when count(*) = count(health_borough.health_borough_name)
                    and count(distinct health_borough.health_borough_name) = 1
                    then min(health_borough.health_borough_name)
            end as unambiguous_health_borough_name
        from {{ ref('stg_ukhfd_old_lsoa_to_new_lsoa_map') }} as bridge
        left join {{ ref('wnl_health_borough_lsoa_2021') }} as health_borough
            on bridge.new_lsoa_code = health_borough.lsoa_2021_code
        group by bridge.old_lsoa_code
    ),
dominant_episode_information as (
    select
        primarykey_id,
        care_professional_main_specialty,
        care_professional_treatment_function
    from {{ ref('stg_sus_apc_spell_episodes') }}
    where dominant_episode_flag = '1'
    qualify row_number() over (
        partition by primarykey_id
        order by episodes_id -- TODO: check if this is correct, if multiple dominant episodes, should we take the first?
    ) = 1
),

episode_end_information as (
    select
        primarykey_id
        , max(end_date)::date as latest_submitted_episode_end_date
    from {{ ref('stg_sus_apc_spell_episodes') }}
    where end_date is not null
    group by primarykey_id
)
select
    /* Information needed to derive standard encounter information */
    core.primarykey_id as visit_occurrence_id
    , core.sk_patient_id
    , 'SUS_APC' as source
    , core.local_patient_identifier

    /* Location */
    , core.spell_commissioning_service_agreement_provider as organisation_id
    , dict_provider.service_provider_name  as organisation_name
    , core.spell_care_location_site_code_of_treatment as site_id
    , dict_site.organisation_name as site_name

    /* Time and date */
    , core.spell_admission_date as start_date
    , core.spell_admission_time as start_time
    , core.spell_discharge_date as end_date
    , core.spell_discharge_time as end_time
    , {{ fin_year_from_date('core.spell_admission_date') }} as financial_year
    , {{ fin_month_from_date('core.spell_admission_date') }} as financial_month
    , admission_dates.fiscal_calendar_month_name as financial_month_name
    , admission_dates.end_of_iso_week_date as week_end_date
    , {{ fin_year_from_date('core.spell_discharge_date') }} as discharge_financial_year
    , {{ fin_month_from_date('core.spell_discharge_date') }} as discharge_financial_month
    , core.spell_referral_decided_to_admit_date as decided_to_admit_date
    , core.spell_discharge_ready_date as discharge_ready_date
    , case
        when core.spell_open_spell_indicator = 0
            and core.spell_discharge_date is null
            then coalesce(
                ep_end.latest_submitted_episode_end_date,
                dateadd(day, core.spell_discharge_length_of_hospital_stay, core.spell_admission_date)::date
            )
        end as estimated_discharge_date
    , estimated_discharge_date is not null as has_estimated_discharge_date
    , case
        when ep_end.latest_submitted_episode_end_date is not null
            and estimated_discharge_date is not null
            then 'EPISODE_END_DATE'
        when estimated_discharge_date is not null
            then 'ADMISSION_PLUS_GROUPER_LOS'
        end as estimated_discharge_date_method
    , core.spell_open_spell_indicator = 1 as is_open_spell
    , core.spell_discharge_length_of_hospital_stay as length_of_stay_days
    , case
        when core.spell_discharge_date is not null
            then datediff(day, core.spell_admission_date, core.spell_discharge_date)
        when core.spell_open_spell_indicator = 1
            then datediff(day, core.spell_admission_date, current_date)
        end as duration_to_date
    , core.spell_commissioning_tariff_calculation_pbr_length_of_stay_unadjusted_days as unadjusted_length_of_stay_days
    , core.spell_commissioning_tariff_calculation_pbr_length_of_stay_excess_bed_days as excess_bed_days

    /* Admission information */
    , core.spell_admission_administrative_category as admission_administrative_category_code
    , dict_administrative_category.description as admission_administrative_category_name
    , core.spell_admission_method as admission_method_code
    , dict_adm_method.admission_method_name as admission_method_name
    , dict_adm_method.admission_method_group as admission_method_group
    , dict_patient_class.patient_classification_name as admission_patient_classification
    , core.spell_admission_source as admission_source_code
    , dict_admission_source.source_of_admission_name as admission_source_desc
    , case
        when core.spell_admission_method in ('11', '12', '13') -- dict_adm_method.admission_method_group = 'Elective'
            and core.spell_admission_patient_classification = '2' -- dict_patient_class.patient_classification_name = 'Day case admission'
            then 'DC' -- Day Case
        when core.spell_admission_method in ('11', '12', '13') -- dict_adm_method.admission_method_group = 'Elective'
            and core.spell_admission_patient_classification = '1' -- dict_patient_class.patient_classification_name = 'Ordinary admission'
            then 'EL' -- Elective
        when core.spell_admission_method in ('11', '12', '13') --  dict_adm_method.admission_method_group = 'Elective'
            and core.spell_admission_patient_classification in ('3', '4') -- dict_patient_class.patient_classification_name in ('Regular day admission', 'Regular night admission')
            then 'RA' -- Regular Attender (day & night)
        when core.spell_admission_method in ('21', '22', '23', '24', '25', '28','2A','2B','2C','2D') -- dict_adm_method.admission_method_group = 'Non-elective - emergency'
            and datediff(day, core.spell_admission_date, core.spell_discharge_date) = 0
            then 'NEL-ZLOS'
        when core.spell_admission_method in ('21', '22', '23', '24', '25', '28','2A','2B','2C','2D') -- dict_adm_method.admission_method_group = 'Non-elective - emergency'
            and datediff(day, core.spell_admission_date, core.spell_discharge_date) >= 1
            then 'NEL-LOS+1'
        when core.spell_admission_method in ('21', '22', '23', '24', '25', '28','2A','2B','2C','2D')
            then null
        when core.spell_admission_method in ('31', '32','82', '83') -- dict_adm_method.admission_method_group in ('Non-elective - Maternity') or dict_adm_method.admission_method_name in ('The birth of a baby', 'Baby born outside the Provider')
            then 'NELNE'
        when core.spell_admission_method = '81' -- dict_adm_method.admission_method_name = 'Transfer'
            then 'TRANSFERS'
        else 'OTHER' end as pod

    /* Discharge information */
    , core.spell_discharge_destination as discharge_destination_code
    , dict_discharge_destination.description as discharge_destination_name
    , core.spell_discharge_method as discharge_method_code
    , dict_discharge_method.description as discharge_method_name
    -- SUS+ derives these days from submitted critical-care activity; dbt passes them through.
    -- Do not subtract the length-of-stay adjustment again from duration.
    , core.spell_length_of_stay_critical_care_days as critical_care_days_for_length_of_stay

    /* Clinical information */
    , core.spell_clinical_coding_grouper_derived_primary_diagnosis as primary_diagnosis_code_icd10
    , dict_diagnosis.description as primary_diagnosis_desc
    , core.spell_clinical_coding_grouper_derived_secondary_diagnosis  as secondary_diagnosis_code
    , core.spell_clinical_coding_grouper_derived_dominant_procedure as primary_procedure_code
    , dict_procedure.description as primary_procedure_desc

    /* Clinician information */
    , dom_ep_info.care_professional_main_specialty as main_specialty_code
    , dict_spec.specialty_name as main_specialty_name
    , dict_spec.specialty_category as main_specialty_category
    , dom_ep_info.care_professional_treatment_function as treatment_function_code
    , dict_treat.specialty_name as treatment_function_code_desc

    /* Commissioning information */
    , coalesce(
        core.spell_commissioning_commissioner_assignment_commissioner
        , core.spell_commissioning_service_agreement_commissioner
    ) as commissioner_code_at_event
    , case
        when core.spell_commissioning_commissioner_assignment_commissioner is not null
            then {{ sus_commissioner_organisation_name('cam_commissioner') }}
        else {{ sus_commissioner_organisation_name('service_commissioner') }}
      end as commissioner_name_at_event
    , case
        when core.spell_commissioning_commissioner_assignment_commissioner is not null
            then 'CAM'
        when core.spell_commissioning_service_agreement_commissioner is not null
            then 'DSCRO'
      end as commissioner_source_at_event
    , core.spell_commissioning_grouping_core_hrg as hrg_code
    , dict_hrg.hrg_description as core_hrg_desc
    , dict_hrg.hrg_chapter_key as core_hrg_chapter
    , dict_hrg.hrg_chapter as core_hrg_chapter_desc
    , iff(core.spell_commissioning_pss_grouping_national_programme_code is null, false, true) as is_specialised_commissioning
    , core.spell_commissioning_pss_grouping_national_programme_code as spec_comm_code
    , dict_pss_sc.spec_comm_desc
    , core.spell_commissioning_pss_grouping_prescribed_service_line_code as pss_service_line_code
    , dict_pss_sl.service_line_number_desc as pss_service_line_desc

    , core.spell_commissioning_tariff_calculation_final_price as cost
    , core.spell_commissioning_service_agreement_provider_reference_number as provider_reference_number
    , core.spell_patient_residence_derived_residence_ccg_from_patient_postcode as residence_area_code_at_event
    , {{ sus_commissioner_organisation_name('residence_area') }} as residence_area_name_at_event
    , core.spell_commissioning_service_agreement_applicable_costing_period as applicable_costing_period
    , core.spell_commissioning_tariff_calculation_excluded_from_pbr as national_tariff_exclusion_code
    , core.spell_commissioning_tariff_calculation_excluded_from_pbr = '2' as is_national_tariff_excluded
    , core.spell_commissioning_tariff_calculation_initial_tariff as national_tariff

    /* patient info at time of event  */
    , core.spell_patient_identity_spell_age as age_at_event
    , core.spell_patient_identity_gender as gender_at_event
    , gen.gender as gender_desc_at_event
    , core.spell_patient_identity_ethnic_category as ethnicity_at_event
    , eth.ethnicity_desc as ethnicity_desc_at_event
    , core.spell_patient_residence_derived_postcode_district as postcode_district_at_event
    , core.spell_patient_residence_derived_lsoa_11 as lsoa_11_at_event
    , core.spell_patient_residence_derived_lsoa_21 as lsoa_21_at_event
    , core.spell_patient_residence_derived_local_authority_district as lad_at_event
    , core.spell_patient_residence_derived_index_of_multiple_deprivation_decile as imd_at_event
    , coalesce(lsoa_imd.unambiguous_imd_2025_decile, core.spell_patient_residence_derived_index_of_multiple_deprivation_decile) as residence_imd_2025_decile
    , lsoa_health.unambiguous_health_borough_name as residence_health_borough_name_at_event
    , core.spell_patient_registration_general_practice as reg_practice_at_event
    , 'APC_SPELL' as visit_occurrence_type


from {{ ref('stg_sus_apc_spell')}} as core

left join {{ ref('stg_dictionary_ip_admissionmethods')}} as dict_adm_method
    ON core.spell_admission_method = dict_adm_method.bk_admission_method_code

left join {{ ref('stg_dictionary_ip_sourceofadmissions') }} as dict_admission_source
    on core.spell_admission_source = dict_admission_source.bk_source_of_admission_code

left join {{ ref('stg_dictionary_dbo_dates') }} as admission_dates
    on core.spell_admission_date = admission_dates.full_date

left join {{ ref('nhs_dd_discharge_destination') }} as dict_discharge_destination
    on core.spell_discharge_destination = dict_discharge_destination.code

left join {{ ref('nhs_dd_administrative_category') }} as dict_administrative_category
    on core.spell_admission_administrative_category = dict_administrative_category.code

left join {{ ref('nhs_dd_discharge_method') }} as dict_discharge_method
    on core.spell_discharge_method = dict_discharge_method.code

left join {{ ref('stg_dictionary_dbo_patientclassification')}} as dict_patient_class
    ON core.spell_admission_patient_classification = dict_patient_class.bk_patient_classification_code

left join {{ ref('stg_dictionary_dbo_diagnosis') }} as dict_diagnosis
    on core.spell_clinical_coding_grouper_derived_primary_diagnosis = dict_diagnosis.code

left join {{ ref('stg_dictionary_dbo_procedure') }} as dict_procedure
    on core.spell_clinical_coding_grouper_derived_dominant_procedure = dict_procedure.code

left join ethnicity_codes as eth
    on core.spell_patient_identity_ethnic_category = eth.bk_ethnicity_code

left join gender_codes as gen
    on core.spell_patient_identity_gender = gen.gender_code

{{ join_sus_commissioner_organisation(
    'core.spell_commissioning_commissioner_assignment_commissioner',
    'cam_commissioner'
) }}

{{ join_sus_commissioner_organisation(
    'core.spell_commissioning_service_agreement_commissioner',
    'service_commissioner'
) }}

{{ join_sus_commissioner_organisation(
    'core.spell_patient_residence_derived_residence_ccg_from_patient_postcode',
    'residence_area'
) }}

LEFT JOIN {{ ref('stg_dictionary_dbo_serviceprovider') }} as dict_provider
    ON core.SPELL_COMMISSIONING_SERVICE_AGREEMENT_PROVIDER = dict_provider.service_provider_full_code

-- site name: site-level treatment code resolves against the full organisation
-- dictionary (hospital sites are type 42; organisation_nhs_provider is trusts
-- only, type 41, so it left site_name null). Mirrors int_sus_uec_encounter.
LEFT JOIN {{ ref('stg_dictionary_dbo_organisation') }} as dict_site
    ON core.spell_care_location_site_code_of_treatment = dict_site.organisation_code

left join dominant_episode_information as dom_ep_info
    ON core.primarykey_id = dom_ep_info.primarykey_id

left join episode_end_information as ep_end
    on core.primarykey_id = ep_end.primarykey_id

left join lsoa_imd_2025 as lsoa_imd
    on core.spell_patient_residence_derived_lsoa_11 = lsoa_imd.old_lsoa_code

left join lsoa_health_borough as lsoa_health
    on core.spell_patient_residence_derived_lsoa_11 = lsoa_health.old_lsoa_code

LEFT JOIN  {{ ref('stg_dictionary_dbo_specialties')}} as dict_spec
    ON  dom_ep_info.care_professional_main_specialty = dict_spec.bk_specialty_code
    and dict_spec.is_main_specialty = TRUE

left join {{ref('stg_dictionary_dbo_specialties')}} as dict_treat
    on dom_ep_info.care_professional_treatment_function = dict_treat.bk_specialty_code
    and dict_treat.is_treatment_function = TRUE

left join
    {{ ref('stg_dictionary_dbo_hrg') }} as dict_hrg
    on core.spell_commissioning_grouping_core_hrg = dict_hrg.hrg_code

left join
    {{ ref('pss_spec_comm')}} as dict_pss_sc
    on core.spell_commissioning_pss_grouping_national_programme_code = dict_pss_sc.spec_comm_code

left join
    {{ ref('pss_service_line')}} as dict_pss_sl
    on core.spell_commissioning_pss_grouping_prescribed_service_line_code = dict_pss_sl.service_line_number_code
