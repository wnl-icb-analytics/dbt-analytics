# How the SUS tables in REPORTING differ from MAIN_DATA

## Replacement tables

All the new tables are in `REPORTING.ACUTE`.

| Activity or code | Old table | New table |
| --- | --- | --- |
| A&E attendances | `ECDS` | `OBT_ENCOUNTER_UEC` |
| Inpatient spells | `IP` | `OBT_ENCOUNTER_APC` |
| Attended outpatient appointments | `OP` | `OBT_ENCOUNTER_OP` |
| All outpatient appointments, including cancellations and missed appointments | No equivalent in `OP` | `OBT_APPOINTMENT_OP` |
| Diagnoses | `IP_DIAGS` and `OP_DIAGS` | `FCT_SUS_DIAGNOSIS` |
| Procedures | `IP_PROCS` and `OP_PROCS` | `FCT_SUS_PROCEDURE` |

### Why has `PRIMARY_ID` become `visit_occurrence_id`?

A primary key identifies one row. The old name `PRIMARY_ID` was confusing
because the same visit can appear on several rows in a code table.
`visit_occurrence_id` identifies the visit across tables.

For example, an A&E attendance with three diagnoses has one row in the
attendance table and three rows in the diagnosis table. All three share
the same `visit_occurrence_id`. Each has its own `diagnosis_id`.

## A&E attendances (ECDS)

### What the new table fixes

- **Duplicate attendances.** MAIN_DATA could repeat a visit and its cost.
  `OBT_ENCOUNTER_UEC` has one row per attendance, including visits with
  no patient ID.
- **Missing information.** MAIN_DATA lost the site code when the site name
  was missing and the departure date when the departure time was missing.
  The new table retains both the code and the date when supplied.
- **Boroughs.** MAIN_DATA sometimes used the commissioner's borough for
  the patient's home address. The new table keeps home and GP practice
  boroughs separate. Missing boroughs remain blank.
- **Commissioner codes.** MAIN_DATA broke some commissioner codes by
  removing `00` from the middle. For example, `A00BC` became `ABC`.
  Reports could miss those visits or count them against the wrong commissioner.

### What changes for reports

| Measure | What changed |
| --- | --- |
| Attendance count | MAIN_DATA counted every row as one attendance. The local measure, `attendance_count`, excludes some older visits also counted at an emergency department on the same site. |
| Activity and spend by commissioner | MAIN_DATA used the service agreement. The national assignment now takes priority. Activity and spend can move between commissioners even when provider totals stay the same. `commissioner_source_at_event` shows which rule applied (`CAM` for national assignment, `DSCRO` for service agreement). |
| Four-hour waits | `is_four_hour_breach` is based on the duration reported by the provider, which can differ from the time between arrival and departure. Exactly 240 minutes is within the standard. A missing duration gives an unknown result. |
| Deprivation | MAIN_DATA used IMD 2019. `deprivation_decile_at_event` uses IMD 2025 where possible, otherwise the decile supplied by SUS. |

### Key column changes

| MAIN_DATA.ECDS | OBT_ENCOUNTER_UEC | Meaning |
| --- | --- | --- |
| `PRIMARY_ID` | `visit_occurrence_id` | Identifies the attendance. |
| `UNIQUE_ID` | `cds_unique_identifier` | The separate identifier for the submitted record. |
| `PATIENT_ID` | `sk_patient_id` | Identifies the patient across visits. |
| `DATETIME_START`, `DATETIME_END` | `arrival_at`, `departure_at` | The dates are also available separately as `start_date` and `end_date`. |
| `FIN_YEAR`, `FIN_MONTH`, `FIN_MONTH_NAME` | `financial_year`, `financial_month`, `financial_month_name` | Both tables use arrival date. `2025/26` is now `202526` and `Apr` is now `April`. |
| `PROVIDER_CODE`, `PROVIDER_SITE_CODE` | `organisation_id`, `site_id` | The provider and the individual site. |
| `COMMISSIONER_CODE`, `COMMISSIONER_NAME` | `commissioner_code_at_event`, `commissioner_name_at_event` | The new table keeps the full code. |
| `GP_CODE`, `GP_NAME` | `reg_practice_at_event`, `reg_practice_name_latest` | The code is the one recorded at the visit. The name is the latest available. |
| `BOROUGH_GP_REG_NAME` | `reg_practice_health_borough_name_latest` | The practice's latest borough. |
| `BOROUGH_PATIENT_RESIDENT_NAME`, `LSOA` | `residence_health_borough_name_at_event`, `lsoa_11_at_event` | `lsoa_21_at_event` gives the area on 2021 boundaries. |
| `PRACTICE_NEIGHBOURHOOD_NAME` | `reg_practice_neighbourhood_name_latest` | The neighbourhood now comes from the practice recorded at the visit. MAIN_DATA preferred the practice in the Personal Demographics Service. |
| `BASE_COST`, `TOTAL_COST` | `national_tariff`, `cost` | The final price in `cost` already includes the market forces adjustment. |
| `AE_ATTENDANCE_TYPE_CODE` | `department_type` | `attendance_category_code` separately identifies first and follow-up visits. |
| `AE_REFERRAL_SOURCE_CODE` | `attendance_source_code` | Who directed the patient to A&E. |
| `DIAGNOSIS_CODE`, `AE_DIAGNOSIS_CODE` | `primary_diagnosis_code_snomed` | Both old fields held the same code. |
| `AE_INVESTIGATION_CODE`, `AE_TREATMENT_CODE` | `primary_investigation_code`, `primary_treatment_code` | The first item in each list. |
| `AE_CHIEF_COMPLAINT_CODE`, `AE_DISCHARGE_DESTINATION_CODE` | `chief_complaint_code`, `discharge_destination_code` | The reason for attending and where the patient went afterwards. |

`TFC_CODE` always showed 180. `decided_to_admit_treatment_function_code`
gives the treatment function recorded at the decision to admit.

`IS_PBR` has no direct replacement. It checked the tariff description.
`is_national_tariff_excluded` records whether the attendance is excluded
from the national tariff.

### Tests and treatments

The attendance table shows only the first investigation and treatment.
`FCT_SUS_UEC_CLINICAL_CODE` includes every recorded investigation, treatment,
comorbidity and coded finding. For example, if a blood test was followed
by an X-ray, both appear in this table. Test results are not included.

### Changes to existing OBT_ENCOUNTER_UEC columns

| Previous column | Current column |
| --- | --- |
| `duration` | `duration_minutes` |
| `acuity` | `acuity_code` |
| `primary_treatment` | `primary_treatment_code` |
| `primary_investigation` | `primary_investigation_code` |

`national_tariff_final_price` duplicated `cost`. The new table keeps
`cost` and drops the duplicate, along with `mff_factor` and `mff_adjustment`.

## Diagnoses (IP_DIAGS and OP_DIAGS)

`FCT_SUS_DIAGNOSIS` brings diagnoses together in one table. The `source`
column distinguishes inpatients (`SUS_APC`), outpatients (`SUS_OP`) and
A&E (`SUS_ECDS`). A&E diagnoses retain their SNOMED CT code even when
there is no matching ICD-10 code.

### What the new table fixes

A hospital stay can include several episodes of care, for example when
a patient moves between consultants. `IP_DIAGS` only included diagnoses
from the episode flagged as dominant. The new table includes every episode,
so more stays can show a particular condition.

### What changes for reports

`is_primary` marks the first diagnosis in each episode or outpatient
appointment. A stay with several episodes can have several primary
diagnoses. `OBT_ENCOUNTER_APC` holds the main diagnosis for the whole stay.

Diagnosis codes now follow a standard format. For example, `E119` becomes
`E11.9`. Two versions of the same code may now count as one.

| Old column | New equivalent |
| --- | --- |
| `PRIMARYKEY_ID` | `visit_occurrence_id` |
| `DIAG_CODE_1` to `DIAG_CODE_52` | `diagnosis_code` holds the code. `code_position` gives its place in the list. |
| `ALL_DIAGS` | Each diagnosis has its own row instead of sharing a single text field. |
| `COUNT_DIAG_CODES` | The old field counted distinct diagnosis codes per visit. The new table retains repeated entries. |

## Procedures (IP_PROCS and OP_PROCS)

`FCT_SUS_PROCEDURE` contains inpatient (`SUS_APC`) and outpatient
(`SUS_OP`) procedures. The `source` column distinguishes the two.

### What the new table fixes

`IP_PROCS` could miss a procedure if it took place outside the dominant
episode. The new table includes procedures from every episode.

### What changes for reports

`is_primary` marks the first procedure in each episode or outpatient
appointment. `OBT_ENCOUNTER_APC` holds the dominant procedure for the
whole stay. The national grouping rules can combine procedures.
`IP.PROCEDURE_CODE` kept only the first four characters of that result.
`OBT_ENCOUNTER_APC` keeps the full value.

| Old column | New equivalent |
| --- | --- |
| `PRIMARYKEY_ID` | `visit_occurrence_id` |
| `PROC_CODE_1` to `PROC_CODE_52` | `procedure_code` holds the code. `code_position` gives its place in the list. |
| `ALL_PROCS` | Each procedure has its own row. `procedure_date` is blank when the date is unknown. |
| `COUNT_PROC_CODES` | The old field counted distinct procedure codes per visit. The new table retains repeated entries. |

## Why totals can differ

- **Visits and codes.** The old numbered columns stopped at 52. The new
  tables have no such limit. A procedure recorded twice during one visit
  gives two rows, one distinct code and one visit. For inpatients, the
  list starts again for each `episode_number`.
- **Outpatient appointments.** Both old and new code tables include
  missed appointments if codes were recorded. `MAIN_DATA.OP` included
  only attended appointments with a recorded date. `OBT_ENCOUNTER_OP`
  includes attended appointments even when the date is missing.
- **Inpatient spells.** The code tables include stays that are still open.
  Their `start_date` is the admission date. `MAIN_DATA.IP` excluded open
  spells. `OBT_ENCOUNTER_APC` includes them and records the discharge
  date in `end_date` when available.
- **Healthcare Resource Groups (HRGs).** `OBT_ENCOUNTER_APC.hrg_code`
  covers the whole stay. `FCT_SUS_HRG` gives the core HRG for each episode
  or outpatient appointment, plus separately priced items such as imaging.
