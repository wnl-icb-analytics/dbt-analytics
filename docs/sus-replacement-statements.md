# Moving SUS reports off MAIN_DATA

Draft for analyst review. The changes in [#1630](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1630)
and [#1626](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1626) still need
production checks. Keep using the current reports until the table owner signs off
the replacement and the team confirms a cutover date.

## ECDS attendances

Use `REPORTING.ACUTE.OBT_ENCOUNTER_UEC`. The December 2026 production check
found the same attendance IDs in both tables. Monthly counts agreed by
provider and by point of delivery (POD) after counting distinct legacy IDs.
Arrival dates, registered practice codes, first clinical codes and final
prices agreed on matched attendances.

### What dbt fixes

- **Repeated attendances.** A reference join in MAIN_DATA could repeat an
  attendance and its cost. The replacement has one row per attendance and
  tests the attendance key on every build.
- **Missing sites and departure dates.** MAIN_DATA lost the site code when
  the name lookup failed and lost the departure date when the time was
  missing. The new table keeps both supplied values. Use `end_date` to count
  departures by day, even when `departure_at` is null.
- **Misleading labels.** MAIN_DATA could show "Code deprecated" for valid
  referral sources. It also displayed a second gender code as the name.
  Use `attendance_source_desc` and `gender_desc_at_event` for chart labels.
  The national practice lookup also fills gaps left by the NCL list.
- **Damaged commissioner codes.** MAIN_DATA removed every `00` in the first
  five characters of the service agreement code, including zeros in the
  middle. dbt preserves the chosen code.
- **Mixed boroughs.** MAIN_DATA could assign the payer's borough to someone
  who lived elsewhere, or use residence when it could not place a practice.
  dbt keeps registration, residence and commissioner separate. Retain an
  unknown group for unmapped or out-of-area records.

### What changes for reports

| Question | Which rule to use |
| --- | --- |
| How many visits were recorded? | Use `count(*)` against the new table. Compare with `count(distinct PRIMARY_ID)` in MAIN_DATA, where `ACTIVITY` was always 1. |
| How many count towards the local attendance measure? | Use `sum(attendance_count)`. It excludes historical streaming records also counted at a co-located emergency department. |
| Who commissioned the visit? | The national assignment method (CAM) takes priority over the service agreement (DSCRO). Check `commissioner_source_at_event`. In 2025/26, activity and spend moved between commissioners even where provider totals agreed. |
| Did the wait exceed four hours? | Use `is_four_hour_breach`. The submitted `duration_minutes` can differ from minutes calculated between timestamps. Exactly 240 minutes is within the standard. Missing duration gives an unknown result. |
| What was the deprivation decile? | MAIN_DATA used IMD 2019. Recalculate the whole trend using `deprivation_decile_at_event`. Use IMD 2025 on 2021 boundaries where available. For a 2011 area, all successor areas must agree. The fallback is the submitted decile of unspecified release. |
| Which treatment function was recorded at the decision to admit? | The old `TFC_CODE` was always 180. Use `decided_to_admit_treatment_function_code` for the recorded decision. `main_specialty_code` remains an assigned emergency medicine value. |

Do not interpret the old zero bed days, `IS_SPEC_COMM = 'N'` or
`IS_GENERAL_ACUTE = 'y'` as findings. They were constants. There is no direct
swap for `IS_PBR`. It tested whether the tariff description was `MAND`.
Inverting `is_national_tariff_excluded` answers a different question.

### Key column swaps

| MAIN_DATA.ECDS | OBT_ENCOUNTER_UEC | Notes |
| --- | --- | --- |
| `PRIMARY_ID`, `UNIQUE_ID` | `visit_occurrence_id`, `cds_unique_identifier` | Join on the numeric visit key. The CDS identifier is separate. |
| `PATIENT_ID` | `sk_patient_id` | Blank and placeholder keys become null. Keep these visits in attendance counts. |
| `DATETIME_START`, `DATETIME_END` | `arrival_at`, `departure_at` | UK time offsets are included. Use `start_date` and `end_date` for local days. |
| `FIN_YEAR`, `FIN_MONTH`, `FIN_MONTH_NAME` | `financial_year`, `financial_month`, `financial_month_name` | Both use arrival and April as month 1. Change `2025/26` to `202526` and `Apr` to `April`. |
| `PROVIDER_CODE`, `PROVIDER_SITE_CODE` | `organisation_id`, `site_id` | A valid site code can have a missing name. |
| `COMMISSIONER_CODE`, `COMMISSIONER_NAME` | `commissioner_code_at_event`, `commissioner_name_at_event` | Recheck filters even on DSCRO rows. |
| `GP_CODE`, `GP_NAME` | `reg_practice_at_event`, `reg_practice_name_latest` | The name is current. |
| `BOROUGH_GP_REG_NAME` | `reg_practice_health_borough_name_latest` | Latest WNL practice mapping. |
| `BOROUGH_PATIENT_RESIDENT_NAME`, `LSOA` | `residence_health_borough_name_at_event`, `lsoa_11_at_event` | Use `lsoa_21_at_event` for 2021 boundaries. |
| `PRACTICE_NEIGHBOURHOOD_NAME` | `reg_practice_neighbourhood_name_latest` | Uses the submitted practice. MAIN_DATA preferred the PDS practice. Residence neighbourhood has no direct equivalent here. |
| `BASE_COST`, `TOTAL_COST` | `national_tariff`, `cost` | MAIN_DATA added the market forces adjustment to tariff. SUS final price includes it already. |
| `AE_ATTENDANCE_TYPE_CODE` | `department_type` | Use `attendance_category_code` for first or follow-up attendance. |
| `AE_REFERRAL_SOURCE_CODE` | `attendance_source_code` | Who directed the patient to emergency care. |
| `DIAGNOSIS_CODE`, `AE_DIAGNOSIS_CODE` | `primary_diagnosis_code_snomed` | Both held the same SNOMED CT code. Filtering on the ICD-10 mapping loses unmapped diagnoses. |
| `AE_INVESTIGATION_CODE`, `AE_TREATMENT_CODE` | `primary_investigation_code`, `primary_treatment_code` | First in each list. The old `PROCEDURE_CODE` was blank. |
| `AE_CHIEF_COMPLAINT_CODE`, `AE_DISCHARGE_DESTINATION_CODE` | `chief_complaint_code`, `discharge_destination_code` | Group by code when comparing labels across versions. |

### Finding codes beyond the first

A report that asks whether an investigation happened at any point will miss
visits if it checks only the first investigation. Once [#1626](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1626)
is deployed, use `FCT_SUS_DIAGNOSIS` for all diagnoses and
`FCT_SUS_UEC_CLINICAL_CODE` for investigations, treatments, comorbidities
and coded findings. Filter on `code_type` and `snomed_code`, then count distinct
`visit_occurrence_id` values. An investigation code does not give the result.

The September review found two gaps in the detailed dbt models. The new
tables passed DEV checks for both. They retain codes when the patient key
is missing and include coded findings even when those are the only records.
Production confirmation is pending.

**Existing dbt users** should change `duration` to `duration_minutes`, `acuity`
to `acuity_code`, `primary_treatment` to `primary_treatment_code` and
`primary_investigation` to `primary_investigation_code`. Use `cost` in place of
`national_tariff_final_price`. The separate `mff_factor` and `mff_adjustment`
columns are being removed.

## IP_DIAGS and OP_DIAGS

Use `REPORTING.ACUTE.FCT_SUS_DIAGNOSIS`. Select `source = 'SUS_APC'` for
inpatient spells or `source = 'SUS_OP'` for outpatient appointments.
`SUS_ECDS` retains the submitted SNOMED CT code alongside any ICD-10 mapping.

### What dbt fixes

IP_DIAGS selected only episodes flagged as dominant. A diagnosis recorded
elsewhere in the spell can now trigger an avoidable admission flag when
the definition allows a diagnosis in any position.

### What changes for reports

Use `is_primary` for the diagnosis in position 1 of each episode. A spell
with several episodes can have several primary diagnoses. For one primary
diagnosis per spell, use the grouper value on `OBT_ENCOUNTER_APC`.

Check exact-match lists. MAIN_DATA kept submitted ICD-10 strings. dbt
standardises them, for example `E119` becomes `E11.9`, and strips trailing
padding. Several submitted variants can become one distinct code.

### Key column swaps

| MAIN_DATA | Use in FCT_SUS_DIAGNOSIS |
| --- | --- |
| `PRIMARYKEY_ID` | `visit_occurrence_id` within the selected source |
| `DIAG_CODE_1` to `DIAG_CODE_52` | `diagnosis_code` at `code_position`. In APC the position restarts for each `episode_number`. |
| `ALL_DIAGS` | Filter `diagnosis_code` directly. Count distinct visits for a flag. |
| `COUNT_DIAG_CODES` | `count(distinct diagnosis_code)` per source and visit |

## IP_PROCS and OP_PROCS

Use `REPORTING.ACUTE.FCT_SUS_PROCEDURE` with the same source filters.

### What dbt fixes

IP_PROCS kept procedures on dominant episodes only. dbt includes each
recorded OPCS-4 position on every episode. A repeated procedure can add
positions without increasing the distinct code count. A missing procedure
date remains unknown. The spell's admission date is not a substitute.

### What changes for reports

Use `is_primary` for the procedure in position 1 of each episode. For OP,
the flag selects position 1 of the appointment for both procedures and
diagnoses.

`IP_PROCS.PROC_CODE_1` was the first procedure on a dominant episode.
`IP.PROCEDURE_CODE` was the first four characters of the spell grouper's
dominant procedure. These can differ. The [SUS unified extract specification](https://digital.nhs.uk/services/secondary-uses-service-sus/secondary-uses-services-sus-sus-replacement)
distinguishes the submitted procedures from the derived spell result.
The [HRG grouper](https://digital.nhs.uk/services/national-casemix-office/the-why-what-and-how-of-casemix/the-casemix-companion/grouping-logic)
can use combinations of procedures. Keep the full spell result for grouping
analysis. Taking its first four characters can discard another code or a
qualifier and cannot identify a unique procedure record.

### Key column swaps

| MAIN_DATA | Use in FCT_SUS_PROCEDURE |
| --- | --- |
| `PRIMARYKEY_ID` | `visit_occurrence_id` within the selected source |
| `PROC_CODE_1` to `PROC_CODE_52` | `procedure_code` at `code_position` and, for APC, `episode_number` |
| `ALL_PROCS` | Filter `procedure_code` directly. Use `procedure_date` for the recorded date. |
| `COUNT_PROC_CODES` | `count(distinct procedure_code)` per source and visit |

## Comparing code totals

The four old tables pivoted positions 1 to 52, taking the maximum code if
a position had competing values. The separate semicolon lists included
repeats and could run past 52. Their count fields counted distinct codes.
In the new tables, `count(*)` counts recorded positions with a non-null code.

Neither OP code table applied the attendance filter in MAIN_DATA.OP.
To reproduce that population, join to `OBT_ENCOUNTER_OP` on
`visit_occurrence_id` and require a non-null `start_date`. Use
`OBT_APPOINTMENT_OP` for all appointments. Likewise, the inpatient code
tables did not apply MAIN_DATA.IP's discharge filter. Use the spell's
`end_date` for discharge-based periods.

Reduce codes to one row per visit before adding costs. A direct join of
three diagnoses to two procedures creates six rows for one visit. For core
and unbundled HRGs use `REPORTING.ACUTE.FCT_SUS_HRG`. An unbundled HRG can
represent separately priced imaging during the same visit.

## Review and sign-off

The inpatient spell and outpatient appointment statements are pending
[#1628](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1628),
[#1629](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1629) and
[#1632](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1632).

For each replacement, compare the deployed REPORTING tables with MAIN_DATA
over the same period. Account for records unique to each population, check
shared fields on matched records and reconcile monthly totals by provider,
commissioner and point of delivery. Keep figures in the approved internal
review record. Record any unexplained differences before sign-off.

| MAIN_DATA | Owner and review date | Production checks | Decision |
| --- | --- | --- | --- |
| ECDS | To confirm | Initial comparison complete. Recheck after #1630. | Pending |
| IP_DIAGS | To confirm | Pending | Pending |
| OP_DIAGS | To confirm | Pending | Pending |
| IP_PROCS | To confirm | Pending | Pending |
| OP_PROCS | To confirm | Pending | Pending |
