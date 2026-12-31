# SUS reporting changes: what's different from MAIN_DATA?

## Replacement tables

All the new tables are in `REPORTING.ACUTE`. A hospital spell is one
continuous stay with a provider. A spell can cover several episodes of
care, for example if another consultant takes over.

| MAIN_DATA | New table | What one row represents |
| --- | --- | --- |
| `ECDS` | `OBT_ENCOUNTER_UEC` | One A&E attendance. |
| `IP` | `OBT_ENCOUNTER_APC` | One hospital spell, even if it covers several episodes. |
| `OP` | `OBT_ENCOUNTER_OP` | One outpatient appointment the patient attended. |
| No equivalent in `OP` | `OBT_APPOINTMENT_OP` | One outpatient appointment, including cancelled and missed appointments. |
| `IP_DIAGS` and `OP_DIAGS` | `FCT_SUS_DIAGNOSIS` | One diagnosis recorded for an inpatient episode, outpatient appointment or A&E attendance. |
| `IP_PROCS` and `OP_PROCS` | `FCT_SUS_PROCEDURE` | One procedure recorded for an inpatient episode or outpatient appointment. |
| No separate table in MAIN_DATA | `FCT_SUS_UEC_CLINICAL_CODE` | One investigation, treatment, comorbidity or clinical finding recorded at A&E. |
| No separate table in MAIN_DATA | `FCT_SUS_HRG` | One Healthcare Resource Group (HRG) recorded for an inpatient episode or outpatient appointment. |

### Why is the visit ID now called `visit_occurrence_id`?

The names `PRIMARY_ID` and `PRIMARYKEY_ID` suggested each row had a
unique ID. The new name, `visit_occurrence_id`, makes clear that the ID
belongs to a spell, appointment or A&E attendance. All diagnoses from
one attendance share that ID. Each has its own `diagnosis_id`.

### How are diagnoses and procedures recorded now?

In MAIN_DATA, the diagnosis and procedure tables used up to 52 numbered
columns for codes on a single row. To find hip replacements, you had to
check every procedure column or search a text list of all the codes.

Each recorded code now has its own row. `FCT_SUS_DIAGNOSIS` holds
diagnoses in `diagnosis_code` and `FCT_SUS_PROCEDURE` holds procedures in
`procedure_code`. Neither table stops at the 52nd code.

You can now use `WHERE procedure_code IN (...)` with your list of hip
replacement codes. The same filter works whether the hip replacement
was the first procedure recorded or the fifteenth.

## A&E attendances (ECDS)

`MAIN_DATA.ECDS` and `OBT_ENCOUNTER_UEC` both include attendances
with no patient ID. Each still has a visit ID.

### What the new table fixes

- **Duplicate attendances.** In rare cases, MAIN_DATA repeated an
  attendance and its cost. `OBT_ENCOUNTER_UEC` has one row per attendance.
- **Site and departure date.** MAIN_DATA could lose the site code when
  it could not find the site name. It also lost the departure date when
  the time was missing. `site_id` and `end_date` now keep the values supplied.
- **Borough of residence.** MAIN_DATA sometimes used the commissioner's
  borough as the patient's home borough. `OBT_ENCOUNTER_UEC` uses the
  patient's home area and leaves the borough blank if it cannot identify one.
- **Commissioner codes.** MAIN_DATA broke some commissioner codes by
  removing `00` from the middle. For example, `A00BC` became `ABC`.
  Reports could miss those visits or count them against the wrong commissioner.

### What changes for reports

| Measure | MAIN_DATA.ECDS | OBT_ENCOUNTER_UEC |
| --- | --- | --- |
| Attendance count | `ACTIVITY` was 1 on every row. | `attendance_count` is 0 for some older urgent care visits that the emergency department on the same site also counted. These rows stay in the table, so the attendance total can be lower than the row count. |
| Four-hour waits | Reports could calculate the wait from arrival and departure times. | `is_four_hour_breach` uses the provider's `duration_minutes`, which can differ from the calculated wait. Only waits over 240 minutes count as breaches. A missing duration leaves the flag blank. |
| Deprivation | `DEPRIVATION_DECILE` used the 2019 Index of Multiple Deprivation (IMD). | `deprivation_decile_at_event` uses IMD 2025 where possible, then the decile supplied by SUS. The same address can fall in a different decile. |

### Why can activity and spend change by commissioner?

MAIN_DATA used the commissioner named in the service agreement.
`OBT_ENCOUNTER_UEC` uses the national Commissioner Assignment Method
(CAM) when SUS supplies a CAM code. Otherwise the service agreement
still applies.

For example, if the service agreement names one ICB and CAM assigns the
visit to another, the second ICB now accounts for the attendance and
its cost. This change alone leaves the hospital's totals unchanged.

`commissioner_source_at_event` shows which rule applied. `CAM` means the
national method, `DSCRO` means the service agreement and a blank means
neither supplied a code.

### Key column changes

| MAIN_DATA.ECDS | OBT_ENCOUNTER_UEC | Meaning |
| --- | --- | --- |
| `PRIMARY_ID` | `visit_occurrence_id` | Identifies the attendance. |
| `UNIQUE_ID` | `cds_unique_identifier` | The separate identifier for the submitted record. |
| `PATIENT_ID` | `sk_patient_id` | Links visits to the same patient when an ID is available. |
| `DATETIME_START`, `DATETIME_END` | `arrival_at`, `departure_at` | The dates are also available separately as `start_date` and `end_date`. |
| `FIN_YEAR`, `FIN_MONTH`, `FIN_MONTH_NAME` | `financial_year`, `financial_month`, `financial_month_name` | Both tables use arrival date. `2025/26` is now `202526` and `Apr` is now `April`. |
| `PROVIDER_CODE`, `PROVIDER_SITE_CODE` | `organisation_id`, `site_id` | The provider and the individual site. |
| `COMMISSIONER_CODE`, `COMMISSIONER_NAME` | `commissioner_code_at_event`, `commissioner_name_at_event` | The new table keeps the full code. |
| `GP_CODE`, `GP_NAME` | `reg_practice_at_event`, `reg_practice_name_latest` | The practice recorded at the visit. The national directory can supply names missing from the old local list. |
| `BOROUGH_GP_REG_NAME` | `reg_practice_health_borough_name_latest` | The practice's latest borough. |
| `BOROUGH_PATIENT_RESIDENT_NAME`, `LSOA` | `residence_health_borough_name_at_event`, `lsoa_11_at_event` | The patient's home borough and local area. `lsoa_11_at_event` uses 2011 boundaries and `lsoa_21_at_event` uses 2021 boundaries. |
| `PRACTICE_NEIGHBOURHOOD_NAME` | `reg_practice_neighbourhood_name_latest` | The neighbourhood now comes from the practice recorded at the visit. MAIN_DATA preferred the practice in the Personal Demographics Service. |
| `BASE_COST`, `TOTAL_COST` | `national_tariff`, `cost` | MAIN_DATA added the market forces adjustment to the base tariff. `cost` comes directly from the final SUS price. Both `TOTAL_COST` and `cost` include the adjustment once. |
| `AE_ATTENDANCE_TYPE_CODE` | `department_type` | `attendance_category_code` separately identifies first and follow-up visits. |
| `AE_REFERRAL_SOURCE_CODE` | `attendance_source_code` | Who directed the patient to A&E. |
| `DIAGNOSIS_CODE`, `AE_DIAGNOSIS_CODE` | `primary_diagnosis_code_snomed` | Both old fields held the same code. |
| `AE_INVESTIGATION_CODE`, `AE_TREATMENT_CODE` | `primary_investigation_code`, `primary_treatment_code` | The first item in each list. |
| `AE_CHIEF_COMPLAINT_CODE`, `AE_DISCHARGE_DESTINATION_CODE` | `chief_complaint_code`, `discharge_destination_code` | The reason for attending and where the patient went afterwards. |

### What replaces `TFC_CODE` and `IS_PBR`?

**Admitting service.** MAIN_DATA set `TFC_CODE` to 180 (Emergency Medicine)
for every attendance, even when the planned admission was to another
service such as General Surgery.
`decided_to_admit_treatment_function_code` gives the intended admitting
service when recorded. `department_type` describes the department attended.

**National tariff.** `OBT_ENCOUNTER_UEC` does not include `IS_PBR`.
For tariff exclusions, use `is_national_tariff_excluded`. `TRUE` means
excluded, `FALSE` means not excluded and a blank means SUS supplied no flag.

MAIN_DATA set `IS_PBR` to 1 only for a tariff description of `MAND`.
A 0 could simply mean the description was missing. It did not establish
that SUS had excluded the attendance.

### Tests and treatments

Like `MAIN_DATA.ECDS`, `OBT_ENCOUNTER_UEC` shows only the first recorded
investigation and the first recorded treatment for each attendance.
`FCT_SUS_UEC_CLINICAL_CODE` has one row per recorded item. `code_type`
identifies investigations, treatments, comorbidities and coded findings.

If a blood test was listed before an X-ray, `OBT_ENCOUNTER_UEC` shows
only the blood test. `FCT_SUS_UEC_CLINICAL_CODE` shows both tests,
without the blood test result or X-ray report.

`FCT_SUS_UEC_OBSERVATION` holds measurements such as temperature in
`observation_value`. `FCT_SUS_UEC_SCORED_ASSESSMENT` holds assessment
scores such as NEWS2. Both link to the attendance by `visit_occurrence_id`.

## Inpatient spells (IP)

`REPORTING.ACUTE.OBT_ENCOUNTER_APC` replaces `MAIN_DATA.IP`. It has one
row per hospital spell, identified by `visit_occurrence_id`. The field
changes below describe the APC update in [#1628](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1628).
Check that the update has reached production before switching a report
to the new field names.

### What the new table fixes

- **Open spells.** MAIN_DATA excluded spells marked as open. The APC
  table keeps them, so an admissions count can include ongoing stays.
  `is_open_spell` uses the status supplied by SUS. A missing `end_date`
  can also occur on a closed spell.
- **Tariff exclusions.** MAIN_DATA interpreted SUS codes 1 and 2 the
  wrong way round. `national_tariff_exclusion_code` keeps the source
  value. Code 0 means the whole spell qualifies, 1 means the spell
  qualifies with some episodes excluded, and 2 means the spell does
  not qualify. `is_national_tariff_excluded` is true only for code 2.
  Reports that used `IS_PBR` can therefore move activity between groups.

### What changes for reports

| Measure | MAIN_DATA.IP | OBT_ENCOUNTER_APC |
| --- | --- | --- |
| Financial period | IP grouped spells by discharge date. | `financial_year` and `financial_month` use admission date. Use `discharge_financial_year` and `discharge_financial_month` for discharge reports. A March admission discharged in April falls in different financial years on the two bases. |
| Discharge counts | IP excluded open spells. | For a like-for-like discharge count, require a submitted `end_date` in the period and exclude spells marked open. Keep any estimated discharge dates out of that comparison. |
| Commissioner activity and spend | IP used the service-agreement commissioner. | The national Commissioner Assignment Method (CAM) takes precedence when SUS supplies it. Otherwise the service agreement applies. `commissioner_source_at_event` shows which rule supplied the code, so counts and spend can move between commissioners. |
| Tariff and cost | Reports may use a tariff or a final price. | `national_tariff` is the initial SUS tariff. `cost` is the final SUS price, which already includes the market forces adjustment. Use `cost` for final price comparisons and avoid applying that adjustment again. |

### Key column changes

| What to move | OBT_ENCOUNTER_APC | Meaning |
| --- | --- | --- |
| Spell identifier | `visit_occurrence_id` | Count spells at this grain. Joining episode-level codes can repeat a spell. |
| CDS identifier | No spell-level equivalent | MAIN_DATA took the CDS ID from episode 1. A spell can have several episode IDs, so the spell table leaves this field out. |
| Admission method and source | `admission_method_code`, `admission_source_code`, `admission_source_desc` | Method describes how the admission was arranged. Source describes where the patient was admitted from. |
| Length of stay | `length_of_stay_days` | The SUS grouper's adjusted length of stay, previously called `duration` in the reporting table. |
| Primary diagnosis and dominant procedure | `primary_diagnosis_code_icd10`, `primary_diagnosis_desc`, `primary_procedure_code`, `primary_procedure_desc` | Spell-level grouper results. Use the diagnosis and procedure tables below for codes from individual episodes. |
| Registered practice and residence | `reg_practice_at_event`, `reg_practice_health_borough_name_latest`, `residence_health_borough_name_at_event` | Practice borough uses the latest mapping of the practice recorded on the spell. An older spell can appear in the practice's current borough. Residence borough follows the patient's home area and can be blank where the lookup cannot identify a borough. |

## Outpatient appointments (OP)

For attended activity, use `REPORTING.ACUTE.OBT_ENCOUNTER_OP`. It keeps
attendance status codes 5 and 6, including attended appointments with
no recorded date. For a denominator that includes missed or cancelled
appointments, use `REPORTING.ACUTE.OBT_APPOINTMENT_OP` and apply your
report's attendance and cancellation rules. The shared field changes in
[#1629](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1629)
and [#1632](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1632)
still need confirmation before documenting their column mappings.

## Diagnoses (IP_DIAGS and OP_DIAGS)

`FCT_SUS_DIAGNOSIS` replaces `IP_DIAGS` and `OP_DIAGS` and also includes
A&E diagnoses. The `source` column identifies inpatients (`SUS_APC`),
outpatients (`SUS_OP`) and A&E (`SUS_ECDS`).

### What the new table fixes

`IP_DIAGS` used only the episode SUS selected as dominant. It could miss
a condition recorded on admission if a later episode was dominant.
`FCT_SUS_DIAGNOSIS` includes diagnoses from every episode.

### What changes for reports

- **Inpatients.** `is_primary` marks the first diagnosis in each
  episode. A spell can have several primary diagnoses. The main diagnosis
  for the whole spell is in `OBT_ENCOUNTER_APC`.
- **Outpatients.** `is_primary` marks the first diagnosis recorded for
  the appointment.
- **A&E.** `MAIN_DATA.ECDS` showed only the primary diagnosis.
  `FCT_SUS_DIAGNOSIS` includes the other diagnoses too. `is_primary`
  follows the provider's primary diagnosis flag. If the lookup has no
  ICD-10 match, `snomed_code` still holds the original SNOMED CT code and
  `diagnosis_code` is blank.

| MAIN_DATA | FCT_SUS_DIAGNOSIS |
| --- | --- |
| `PRIMARYKEY_ID` | `visit_occurrence_id` |
| `DIAG_CODE_1` to `DIAG_CODE_52` | `diagnosis_code` holds the ICD-10 code. Inpatient and outpatient codes such as `E119` and `E11.9` now both appear as `E11.9`. |
| `ALL_DIAGS` | Each diagnosis has its own row. `code_position` gives its place in the list and `episode_number` identifies the inpatient episode. |
| `COUNT_DIAG_CODES` | MAIN_DATA counted distinct codes. The new table keeps repeated diagnoses, so counting rows can give a higher total. |

## Procedures (IP_PROCS and OP_PROCS)

`FCT_SUS_PROCEDURE` replaces `IP_PROCS` and `OP_PROCS`. The `source`
column identifies inpatient (`SUS_APC`) and outpatient (`SUS_OP`) procedures.

### What the new table fixes

`IP_PROCS` only included procedures from the episode SUS selected as
dominant. `FCT_SUS_PROCEDURE` includes procedures from every episode.

### What changes for reports

`is_primary` marks the first procedure recorded in each inpatient episode
or outpatient appointment. A spell with several episodes can therefore
have several primary procedures.

The dominant procedure for the whole spell can combine two procedure
codes under national grouping rules. `MAIN_DATA.IP.PROCEDURE_CODE` kept
only the first four characters. `OBT_ENCOUNTER_APC` keeps the full result
and `FCT_SUS_PROCEDURE` keeps the individual codes.

| MAIN_DATA | FCT_SUS_PROCEDURE |
| --- | --- |
| `PRIMARYKEY_ID` | `visit_occurrence_id` |
| `PROC_CODE_1` to `PROC_CODE_52` | `procedure_code` holds the OPCS-4 code. `code_position` gives its place in the list and `episode_number` identifies the inpatient episode. |
| `ALL_PROCS` | Each procedure has its own row with a `procedure_date` where available. |
| `COUNT_PROC_CODES` | MAIN_DATA counted distinct codes. The new table keeps repeated procedures, so counting rows can give a higher total. |

## Why totals can differ

- **Outpatient appointments.** `MAIN_DATA.OP` required a recorded date.
  When comparing it with the attended table, apply the same date
  requirement. Both old and new code tables can include missed
  appointments if codes were recorded.
- **Inpatient spells.** Match the open-spell filter and the admission or
  discharge date basis before comparing totals. Inpatient diagnosis and
  procedure tables use the admission date for `start_date`.
- **Healthcare Resource Groups (HRGs).** `OBT_ENCOUNTER_APC.hrg_code`
  covers the whole stay. In `FCT_SUS_HRG`, `hrg_type` distinguishes
  the main HRG for an episode or appointment (`core`) from separately
  priced items such as imaging (`unbundled`). One stay can have several HRGs.
