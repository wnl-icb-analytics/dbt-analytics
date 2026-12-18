{{
    config(
        materialized='semantic_view',
        schema='SEMANTIC'
    )
}}

{#
    SUS Acute Activity Semantic View
    ================================

    APC is admission-spell grain, UEC is A&E-attendance grain, and OP is
    attended-outpatient-appointment grain. Do not mix settings in one query.
    Cost is the SUS listed/national price, not actual provider cost; use
    sem_cost_index for SLAM actual provider cost.

#}

TABLES(
    apc AS {{ ref('obt_encounter_apc') }}
        PRIMARY KEY (visit_occurrence_id)
        COMMENT = 'Admitted patient care admission spells',

    uec AS {{ ref('obt_encounter_uec') }}
        PRIMARY KEY (visit_occurrence_id)
        COMMENT = 'Urgent and emergency care attendances',

    op AS {{ ref('obt_encounter_op') }}
        PRIMARY KEY (visit_occurrence_id)
        COMMENT = 'Attended outpatient appointments'
)

FACTS(
    apc.apc_length_of_stay_days AS length_of_stay_days COMMENT = 'Admission spell length of stay in days',
    apc.apc_length_of_stay_to_date_days AS duration_to_date COMMENT = 'Length of stay in days including ongoing stays to current date',
    uec.uec_duration_minutes AS duration_minutes COMMENT = 'Urgent and emergency care attendance duration in minutes'
)

DIMENSIONS(
    -- Cross-dataset linkage keys
    apc.apc_sk_patient_id AS sk_patient_id COMMENT = 'Pseudonymised patient key for cross-dataset linkage to sem_olids_population.sk_patient_id. Join CTEs on sk_patient_id, then aggregate. Never return sk_patient_id in final results.',
    uec.uec_sk_patient_id AS sk_patient_id COMMENT = 'Pseudonymised patient key for cross-dataset linkage to sem_olids_population.sk_patient_id. Join CTEs on sk_patient_id, then aggregate. Never return sk_patient_id in final results.',
    op.op_sk_patient_id AS sk_patient_id COMMENT = 'Pseudonymised patient key for cross-dataset linkage to sem_olids_population.sk_patient_id. Join CTEs on sk_patient_id, then aggregate. Never return sk_patient_id in final results.',

    -- APC admission spells
    apc.apc_start_date AS start_date COMMENT = 'Admission spell start date',
    apc.apc_end_date AS end_date COMMENT = 'Admission spell end date',
    apc.apc_provider_id AS organisation_id COMMENT = 'Provider organisation identifier',
    apc.apc_provider_name AS organisation_name COMMENT = 'Provider organisation name',
    apc.apc_site_id AS site_id COMMENT = 'Provider site identifier',
    apc.apc_site_name AS site_name COMMENT = 'Provider site name',
    apc.apc_pod AS pod COMMENT = 'Point of delivery',
    apc.apc_admission_method_code AS admission_method_code COMMENT = 'Admission method code',
    apc.apc_admission_method_name AS admission_method_name COMMENT = 'Admission method name',
    apc.apc_admission_method_group AS admission_method_group COMMENT = 'Admission method group',
    apc.apc_admission_administrative_category_code AS admission_administrative_category_code COMMENT = 'Administrative category code at the start of the admission spell. Null means SUS+ supplied no code.',
    apc.apc_admission_administrative_category_name AS admission_administrative_category_name COMMENT = 'NHS Data Dictionary description of the administrative category at the start of the spell. Null when the supplied code is missing or unmatched.',
    apc.apc_patient_classification AS admission_patient_classification COMMENT = 'Admission patient classification',
    apc.apc_main_specialty_code AS main_specialty_code COMMENT = 'Main specialty code',
    apc.apc_main_specialty_name AS main_specialty_name COMMENT = 'Main specialty name',
    apc.apc_main_specialty_category AS main_specialty_category COMMENT = 'Main specialty category',
    apc.apc_treatment_function_code AS treatment_function_code COMMENT = 'Treatment function code',
    apc.apc_treatment_function_description AS treatment_function_code_desc COMMENT = 'Treatment function description',
    apc.apc_hrg_code AS hrg_code COMMENT = 'HRG code',
    apc.apc_hrg_description AS core_hrg_desc COMMENT = 'HRG description',
    apc.apc_hrg_chapter AS core_hrg_chapter COMMENT = 'HRG chapter',
    apc.apc_hrg_chapter_description AS core_hrg_chapter_desc COMMENT = 'HRG chapter description',
    apc.apc_age_at_event AS age_at_event COMMENT = 'Age at admission spell',
    apc.apc_gender_at_event AS gender_desc_at_event COMMENT = 'Gender at admission spell',
    apc.apc_commissioner_code AS commissioner_code_at_event COMMENT = 'Commissioner Assignment Method (CAM) commissioner when supplied; otherwise the service-agreement/DSCRO commissioner.',
    apc.apc_commissioner_name AS commissioner_name_at_event COMMENT = 'Latest available organisation name for the commissioner code, not the name at the activity date. Null when the code is missing or has no organisation lookup match.',
    apc.apc_commissioner_source AS commissioner_source_at_event COMMENT = 'CAM when the Commissioner Assignment Method supplied the selected commissioner; otherwise DSCRO when the service-agreement commissioner was used. Null when neither source supplied a commissioner.',

    -- UEC attendances
    uec.uec_start_date AS start_date COMMENT = 'Urgent and emergency care arrival date',
    uec.uec_end_date AS end_date COMMENT = 'Urgent and emergency care departure date',
    uec.uec_provider_id AS organisation_id COMMENT = 'Provider organisation identifier',
    uec.uec_provider_name AS organisation_name COMMENT = 'Provider organisation name',
    uec.uec_site_id AS site_id COMMENT = 'Provider site identifier',
    uec.uec_site_name AS site_name COMMENT = 'Provider site name',
    uec.uec_pod AS pod COMMENT = 'Point of delivery',
    uec.uec_department_type AS department_type COMMENT = 'Urgent and emergency care department type',
    uec.uec_arrival_mode AS arrival_mode_desc COMMENT = 'UEC arrival mode: own transport (~72%), emergency road ambulance (~13%), public transport (~10%), or less common ambulance/police/prison/air transport. NULL means not recorded.',
    uec.uec_discharge_destination AS discharge_destination_desc COMMENT = 'UEC discharge destination after the attendance',
    uec.uec_is_four_hour_breach AS is_four_hour_breach COMMENT = 'True on a UEC attendance when arrival-to-departure time is over 240 minutes. Exactly 240 minutes is within the four-hour standard. Null when duration is missing. Follows NHS England A&E Attendances and Emergency Admissions definitions v5.0, page 7.',
    uec.uec_main_specialty_code AS main_specialty_code COMMENT = 'Main specialty code',
    uec.uec_main_specialty_name AS main_specialty_name COMMENT = 'Main specialty name',
    uec.uec_hrg_code AS hrg_code COMMENT = 'HRG code',
    uec.uec_hrg_description AS core_hrg_desc COMMENT = 'HRG description',
    uec.uec_hrg_chapter AS core_hrg_chapter COMMENT = 'HRG chapter',
    uec.uec_hrg_chapter_description AS core_hrg_chapter_desc COMMENT = 'HRG chapter description',
    uec.uec_age_at_event AS age_at_event COMMENT = 'Age at attendance',
    uec.uec_gender_at_event AS gender_desc_at_event COMMENT = 'Gender at attendance',
    uec.uec_residence_health_borough_name AS residence_health_borough_name_at_event COMMENT = 'Legacy CCG-based WNL or NCL health borough of residence at the attendance. Uses the supplied LSOA 2021, or LSOA 2011 only where every mapped 2021 successor is the same borough. Null means outside WNL/NCL or no usable LSOA.',
    uec.uec_commissioner_code AS commissioner_code_at_event COMMENT = 'Commissioner code at the attendance. CAM is preferred when supplied; otherwise the DSCRO service-agreement commissioner. CAM starts in 2024 and is incomplete that year, so earlier attendances use DSCRO.',
    uec.uec_commissioner_name AS commissioner_name_at_event COMMENT = 'Latest available organisation name for the commissioner code at the attendance, not the name at the activity date.',
    uec.uec_commissioner_source AS commissioner_source_at_event COMMENT = 'CAM when the Commissioner Assignment Method supplied the commissioner; otherwise DSCRO. Null when neither source supplied a commissioner.',

    -- Outpatient attended appointments
    op.op_start_date AS start_date COMMENT = 'Outpatient appointment date',
    op.op_provider_id AS organisation_id COMMENT = 'Provider organisation identifier',
    op.op_provider_name AS organisation_name COMMENT = 'Provider organisation name',
    op.op_site_id AS site_id COMMENT = 'Provider site identifier',
    op.op_site_name AS site_name COMMENT = 'Provider site name',
    op.op_pod AS pod COMMENT = 'Outpatient point of delivery. Values are OPFA-F2F, OPFA-NFTF, OPFUP-F2F, OPFUP-NFTF, OPPROC-FA, OPPROC-FU, OPPROC and UNKNOWN.',
    op.op_attendance_category AS appointment_attended_or_dna COMMENT = 'Appointment attendance category',
    op.op_attendance_outcome AS appointment_attendance_outcome_desc COMMENT = 'Appointment attendance outcome',
    op.op_first_attendance AS appointment_first_attendance COMMENT = 'First or follow-up attendance',
    op.op_main_specialty_code AS main_specialty_code COMMENT = 'Main specialty code',
    op.op_main_specialty_name AS main_specialty_name COMMENT = 'Main specialty name',
    op.op_main_specialty_category AS main_specialty_category COMMENT = 'Main specialty category',
    op.op_treatment_function_code AS treatment_function_code COMMENT = 'Treatment function code',
    op.op_treatment_function_description AS treatment_function_code_desc COMMENT = 'Treatment function description',
    op.op_hrg_code AS core_hrg_code COMMENT = 'HRG code',
    op.op_hrg_description AS core_hrg_desc COMMENT = 'HRG description',
    op.op_hrg_chapter AS core_hrg_chapter COMMENT = 'HRG chapter',
    op.op_hrg_chapter_description AS core_hrg_chapter_desc COMMENT = 'HRG chapter description',
    op.op_age_at_event AS age_at_event COMMENT = 'Age at appointment',
    op.op_gender_at_event AS gender_desc_at_event COMMENT = 'Gender at appointment',
    op.op_commissioner_code AS commissioner_code_at_event COMMENT = 'Commissioner Assignment Method (CAM) commissioner when supplied; otherwise the service-agreement/DSCRO commissioner.',
    op.op_commissioner_name AS commissioner_name_at_event COMMENT = 'Latest available organisation name for the commissioner code, not the name at the activity date.',
    op.op_commissioner_source AS commissioner_source_at_event COMMENT = 'CAM when the Commissioner Assignment Method supplied the selected commissioner; otherwise DSCRO. Null when neither source supplied a code.'
)

METRICS(
    apc.apc_spell_count AS COUNT(apc.visit_occurrence_id) COMMENT = 'Admission spells',
    apc.apc_patient_count AS COUNT(DISTINCT apc.sk_patient_id) COMMENT = 'People with admission spells',
    apc.apc_total_cost AS SUM(apc.cost) COMMENT = 'SUS listed/national price, not actual provider cost',
    apc.apc_avg_length_of_stay_days AS AVG(apc.length_of_stay_days) COMMENT = 'Average admission spell length of stay in days',
    apc.apc_total_length_of_stay_days AS SUM(apc.length_of_stay_days) COMMENT = 'Total admission spell length of stay in days',
    uec.uec_attendance_count AS COUNT(uec.visit_occurrence_id) COMMENT = 'Urgent and emergency care attendances',
    uec.uec_patient_count AS COUNT(DISTINCT uec.sk_patient_id) COMMENT = 'People with urgent and emergency care attendances',
    uec.uec_total_cost AS SUM(uec.cost) COMMENT = 'SUS listed/national price, not actual provider cost',
    uec.uec_four_hour_breach_count AS COUNT_IF(uec.is_four_hour_breach) COMMENT = 'UEC attendances with arrival-to-departure time over 240 minutes. Null duration is not counted. Filter the report population, then divide by uec_attendance_count; this view does not publish that rate.',
    op.op_attendance_count AS COUNT(op.visit_occurrence_id) COMMENT = 'Attended outpatient appointments',
    op.op_patient_count AS COUNT(DISTINCT op.sk_patient_id) COMMENT = 'People with attended outpatient appointments',
    op.op_total_cost AS SUM(op.cost) COMMENT = 'SUS listed/national price, not actual provider cost'
)

COMMENT = 'SUS Acute Activity Semantic View - APC admission spells, UEC A&E attendances, and attended outpatient appointments. Cost is SUS listed/national price, not actual provider cost. Do not mix settings in one query. Coverage: UEC and OP from 2018-04; APC reaches back to the 1990s but validate density before long trends. Planned APC admissions can carry a future apc_start_date - filter apc_start_date <= CURRENT_DATE for activity to date. APC spells include the administrative category at the start of the spell. UEC rows include the four-hour breach flag and uec_four_hour_breach_count. APC, UEC and OP include commissioner code, name and source. CAM is preferred when supplied; otherwise DSCRO. The name is the latest available organisation name, not the name at the activity date.'
AI_SQL_GENERATION 'APC is admission-spell grain, UEC is A&E-attendance grain, and OP is attended outpatient-appointment grain; never mix settings. For cross-dataset linkage, query each semantic view in its own CTE, reduce each CTE to one row per sk_patient_id or aligned period before joining, then aggregate. Use the setting-prefixed key for people (COUNT(DISTINCT apc_sk_patient_id), COUNT(DISTINCT uec_sk_patient_id) or COUNT(DISTINCT op_sk_patient_id)) or the apc/uec/op_patient_count metrics, and the view metric for events; keep these keys out of final output. Only ~30% of UEC people and ~32% of UEC attendances link to an active GP registration, so linked cohorts are incomplete. Example: SELECT apc_admission_method_group, AGG(apc_patient_count), AGG(apc_spell_count) FROM SEM_SUS_ACUTE_ACTIVITY WHERE apc_admission_method_group = ''Non-elective - emergency'' GROUP BY apc_admission_method_group. Example linkage: reduce an active population cohort in sem_olids_population and APC events here before joining on sk_patient_id. sk_patient_id in sem_olids_population is a representative key over a many-to-many person-patient mapping, so linked cohort counts are approximate at the margins. Use apc_start_date for APC date windows. The view has no diagnosis fields (no ICD-10 or SNOMED codes). Approximate condition-specific admissions as all-cause admissions of an OLIDS register cohort (for example has_heart_failure in sem_olids_population, linked on sk_patient_id), or by HRG code or chapter; say which approximation was used. Cost is the SUS listed/national price; use sem_cost_index for SLAM actual provider cost. Group APC spells by apc_admission_administrative_category_code or apc_admission_administrative_category_name; the name is the NHS Data Dictionary description and is null when the code is missing or unmatched. uec_is_four_hour_breach applies to UEC rows only: true when arrival-to-departure time is over 240 minutes, false at 240 minutes or less, and null when duration is missing. Use AGG(uec_four_hour_breach_count) for breaches. There is no breach-rate metric. Filter the report population first, then divide AGG(uec_four_hour_breach_count) by AGG(uec_attendance_count). Do not present an unfiltered ratio as national four-hour performance. For commissioner filters use apc_commissioner_code, apc_commissioner_name and apc_commissioner_source, or the same three names with a uec_ or op_ prefix. CAM is preferred when supplied; otherwise DSCRO. The name is the latest available organisation name, not the name at the activity date. For UEC, CAM starts in 2024, so earlier attendances use DSCRO. For UEC residence use uec_residence_health_borough_name; null means outside WNL/NCL or no usable LSOA. Outpatient procedures are op_pod LIKE ''OPPROC%'' (covers OPPROC-FA, OPPROC-FU and OPPROC), not op_pod = ''OPPROC''.'
AI_QUESTION_CATEGORIZATION 'Use this view for: emergency admissions, A&E attendances, outpatient attendances, acute activity and SUS listed cost by provider or specialty, admission administrative category, four-hour A&E breaches, and acute utilisation of OLIDS-defined cohorts via sk_patient_id joins to sem_olids_population. It has no diagnosis fields, so admissions for a named condition can only be approximated.'
