# Moving SUS reports from MAIN_DATA to REPORTING

## Which table do I need?

All the new tables are in `REPORTING.ACUTE`.

| What are you counting? | Old table | New table |
| --- | --- | --- |
| A&E attendances | `ECDS` | `OBT_ENCOUNTER_UEC` |
| Inpatient spells | `IP` | `OBT_ENCOUNTER_APC` |
| Attended outpatient appointments | `OP` | `OBT_ENCOUNTER_OP` |
| All outpatient appointments, including cancellations and missed appointments | No equivalent in `OP` | `OBT_APPOINTMENT_OP` |
| Diagnoses | `IP_DIAGS` and `OP_DIAGS` | `FCT_SUS_DIAGNOSIS` |
| Procedures | `IP_PROCS` and `OP_PROCS` | `FCT_SUS_PROCEDURE` |

### Why has `PRIMARY_ID` become `visit_occurrence_id`?

A primary key identifies one row in a table. The old name `PRIMARY_ID`
was confusing because the same visit can appear on several rows in a
code table. `visit_occurrence_id` tells you what the number identifies.

For example, an A&E attendance with three diagnoses has one row in the
attendance table and three rows in the diagnosis table. All three share
the same `visit_occurrence_id`. Each has its own `diagnosis_id`.

Use `visit_occurrence_id` to link the tables. When counting attendances or
adding up costs, count each visit once. In this example, adding the cost
on all three rows would triple the spend.

## A&E attendances (ECDS)

Use `OBT_ENCOUNTER_UEC`. Each row is one attendance.

### What the new table fixes

- **Duplicate attendances.** MAIN_DATA could repeat a visit and its cost.
  To compare totals, count each `PRIMARY_ID` once in MAIN_DATA.
- **Missing information.** You can use the site code even if the site name
  is missing, and the departure date even if the departure time is missing.
- **Boroughs.** MAIN_DATA sometimes used the commissioner's borough for
  the patient's home address. The new table keeps home and GP practice
  boroughs separate. Keep an "Unknown" group for missing boroughs.
- **Commissioner codes.** MAIN_DATA removed pairs of zeros from codes.
  For example, `A00BC` would appear as `ABC`. Check the codes saved in your
  report against `commissioner_code_at_event` and replace shortened codes.

### What changes for reports

| Question | What to use |
| --- | --- |
| How many visits were recorded? | Count the rows in `OBT_ENCOUNTER_UEC`. Include visits with a missing patient ID. |
| How many count towards the local attendance measure? | Add up `attendance_count`. This excludes some older records where the same visit was also counted at an emergency department on the same site. |
| Why has spend moved between commissioners? | The national commissioner assignment takes priority over the service agreement. `commissioner_source_at_event` shows which was used (`CAM` for national assignment, `DSCRO` for service agreement). Provider totals can stay the same. |
| Did the wait exceed four hours? | Use `is_four_hour_breach`. Exactly 240 minutes is within the standard. If the reported duration is missing, the answer is unknown. |
| Why have deprivation figures changed? | MAIN_DATA used IMD 2019. `deprivation_decile_at_event` uses IMD 2025 where possible, otherwise the decile supplied by SUS. Recalculate the whole trend using the new field. |

### Key column swaps

| MAIN_DATA.ECDS | OBT_ENCOUNTER_UEC | What to check |
| --- | --- | --- |
| `PRIMARY_ID` | `visit_occurrence_id` | Use this to link visits to codes. `UNIQUE_ID` is a separate identifier, now `cds_unique_identifier`. |
| `PATIENT_ID` | `sk_patient_id` | The same patient can have several visits. |
| `DATETIME_START`, `DATETIME_END` | `arrival_at`, `departure_at` | Use `start_date` and `end_date` for daily counts. |
| `FIN_YEAR`, `FIN_MONTH`, `FIN_MONTH_NAME` | `financial_year`, `financial_month`, `financial_month_name` | Both use arrival date. Update filters such as `2025/26` to `202526` and `Apr` to `April`. |
| `PROVIDER_CODE`, `PROVIDER_SITE_CODE` | `organisation_id`, `site_id` | Use `site_id` for the individual site. |
| `COMMISSIONER_CODE`, `COMMISSIONER_NAME` | `commissioner_code_at_event`, `commissioner_name_at_event` | Use the full commissioner code. |
| `GP_CODE`, `GP_NAME` | `reg_practice_at_event`, `reg_practice_name_latest` | The code is the one recorded at the visit. The name is the latest available. |
| `BOROUGH_GP_REG_NAME` | `reg_practice_health_borough_name_latest` | The practice's latest borough. |
| `BOROUGH_PATIENT_RESIDENT_NAME`, `LSOA` | `residence_health_borough_name_at_event`, `lsoa_11_at_event` | Use `lsoa_21_at_event` for 2021 boundaries. |
| `PRACTICE_NEIGHBOURHOOD_NAME` | `reg_practice_neighbourhood_name_latest` | Uses the practice recorded at the visit. MAIN_DATA preferred the practice in the Personal Demographics Service. |
| `BASE_COST`, `TOTAL_COST` | `national_tariff`, `cost` | Use `cost` for the final price. It already includes the market forces adjustment. |
| `AE_ATTENDANCE_TYPE_CODE` | `department_type` | For first or follow-up visits use `attendance_category_code`. |
| `AE_REFERRAL_SOURCE_CODE` | `attendance_source_code` | Who directed the patient to A&E. |
| `DIAGNOSIS_CODE`, `AE_DIAGNOSIS_CODE` | `primary_diagnosis_code_snomed` | Both old fields held the same code. Some diagnoses have no ICD-10 equivalent. |
| `AE_INVESTIGATION_CODE`, `AE_TREATMENT_CODE` | `primary_investigation_code`, `primary_treatment_code` | These show only the first item in each list. |
| `AE_CHIEF_COMPLAINT_CODE`, `AE_DISCHARGE_DESTINATION_CODE` | `chief_complaint_code`, `discharge_destination_code` | Compare codes if the labels have changed. |

Two old fields need particular care. `TFC_CODE` always showed 180. Use
`decided_to_admit_treatment_function_code` for the specialty recorded at
the decision to admit. There is no direct replacement for `IS_PBR`. It
checked the tariff description, so reversing `is_national_tariff_excluded`
can give a different answer.

### Was a particular test or treatment recorded?

The attendance table shows only the first investigation. If someone had
a blood test followed by an X-ray, you would miss the X-ray. To find all
recorded tests and treatments, use `FCT_SUS_UEC_CLINICAL_CODE`.

1. Choose `investigation` or `treatment` in `code_type`.
2. Find the test or treatment by name in `snomed_desc` or by code in `snomed_code`.
3. Match the visits to `OBT_ENCOUNTER_UEC` using `visit_occurrence_id`.
   Count each matching attendance once.

Test results are not included.

### If you already use OBT_ENCOUNTER_UEC

| Previous column | Use now |
| --- | --- |
| `duration` | `duration_minutes` |
| `acuity` | `acuity_code` |
| `primary_treatment` | `primary_treatment_code` |
| `primary_investigation` | `primary_investigation_code` |
| `national_tariff_final_price` | `cost` |

Remove `mff_factor` and `mff_adjustment` from your calculations. Applying
them to `cost` would count the adjustment twice.

## Diagnoses (IP_DIAGS and OP_DIAGS)

Use `FCT_SUS_DIAGNOSIS`. Choose `SUS_APC` in `source` for inpatients,
`SUS_OP` for outpatients or `SUS_ECDS` for A&E. For A&E, use `snomed_code`
to include diagnoses without an ICD-10 code.

### What the new table fixes

A hospital stay can include several episodes of care, for example when
a patient moves between consultants. `IP_DIAGS` only included diagnoses
from the episode flagged as dominant. The new table includes every episode.
You may find more spells with a particular condition.

### What changes for reports

If you need one main diagnosis for the whole stay, use
`OBT_ENCOUNTER_APC`. In the diagnosis table, `is_primary` marks the first
diagnosis in **each episode**. For outpatients, it marks the first
diagnosis on the appointment.

Check any saved lists of diagnosis codes. For example, `E119` becomes
`E11.9`. Two versions of the same code may now count as one.

| Old column | Use now |
| --- | --- |
| `PRIMARYKEY_ID` | `visit_occurrence_id` |
| `DIAG_CODE_1` to `DIAG_CODE_52` | `diagnosis_code` holds the code. `code_position` gives its place in the list. |
| `ALL_DIAGS` | Look for the code in `diagnosis_code`. |
| `COUNT_DIAG_CODES` | Count different `diagnosis_code` values per visit. |

## Procedures (IP_PROCS and OP_PROCS)

Use `FCT_SUS_PROCEDURE`. Choose `SUS_APC` in `source` for inpatients
or `SUS_OP` for outpatients.

### What the new table fixes

`IP_PROCS` could miss a procedure if it took place outside the dominant
episode. The new table includes procedures from every episode. Use
`procedure_date` for the date of the procedure. If it is missing, the
admission date cannot tell you when the procedure took place.

### What changes for reports

For the first procedure in each episode or outpatient appointment, use
`is_primary`. For the dominant procedure for the whole stay, use
`OBT_ENCOUNTER_APC`. The national grouping rules can combine procedures.
`IP.PROCEDURE_CODE` kept only the first four characters of that result,
so a filter based on the old field may miss a combination.

| Old column | Use now |
| --- | --- |
| `PRIMARYKEY_ID` | `visit_occurrence_id` |
| `PROC_CODE_1` to `PROC_CODE_52` | `procedure_code` holds the code. `code_position` gives its place in the list. |
| `ALL_PROCS` | Look for the code in `procedure_code`. |
| `COUNT_PROC_CODES` | Count different `procedure_code` values per visit. |

## Checking your totals

- **Visits or codes?** The old numbered columns stopped at 52. Each recorded
  code now has its own row. A procedure recorded twice counts as two entries,
  one distinct code and one visit. For inpatients, the list starts again
  for each `episode_number`.
- **Outpatient attendances?** The code tables include missed appointments
  if codes were recorded. Match to `OBT_ENCOUNTER_OP` for attended visits.
  To compare with `MAIN_DATA.OP`, also exclude missing appointment dates.
- **Inpatient discharges?** Match to `OBT_ENCOUNTER_APC` and use `end_date`
  for the discharge period. The code table uses the admission date.
- **Healthcare Resource Groups (HRGs)?** Use `OBT_ENCOUNTER_APC.hrg_code`
  for the whole spell. `FCT_SUS_HRG` gives the core HRG for each episode
  or outpatient appointment, plus any separately priced items such as imaging.
