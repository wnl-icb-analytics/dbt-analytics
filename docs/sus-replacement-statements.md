# Moving SUS reports off MAIN_DATA

Draft for analyst review. The changes in [#1630](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1630)
and [#1626](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1626) still need
production checks. Keep using the current reports until the table owner signs off
the replacement and the team confirms a cutover date.

## ECDS attendances

Use `REPORTING.ACUTE.OBT_ENCOUNTER_UEC`. It has one row per attendance.
The December 2026 production check found the same attendance IDs in both tables.
MAIN_DATA repeated some IDs. Monthly counts agreed by provider and by
point of delivery (POD) when we counted distinct IDs in MAIN_DATA. The
commissioner breakdown changed.

### Counting activity and waits

| MAIN_DATA.ECDS | Use in OBT_ENCOUNTER_UEC | Effect on a report |
| --- | --- | --- |
| `PRIMARY_ID` | `visit_occurrence_id` | The text key becomes a number. Use it to join attendance records. |
| `UNIQUE_ID` | `cds_unique_identifier` | This is the submitted CDS identifier. |
| `PATIENT_ID` | `sk_patient_id` | Blank and placeholder keys become null. A patient count can change even when attendance counts agree. |
| `sum(ACTIVITY)` | `count(*)` | The old field was always 1. Compare with `count(distinct PRIMARY_ID)` to remove old duplicates. |
| `DATETIME_START`, `DATETIME_END` | `arrival_at`, `departure_at` | The new timestamps include UK time offsets. Use `start_date` and `end_date` for local calendar days. |
| `FIN_YEAR`, `FIN_MONTH`, `FIN_MONTH_NAME` | `financial_year`, `financial_month`, `financial_month_name` | Both use arrival and count April as 1. Change filters such as `2025/26` to `202526` and `Apr` to `April`. |
| `PROVIDER_CODE`, `PROVIDER_SITE_CODE` | `organisation_id`, `site_id` | A submitted site code can now appear even if the site lookup has no name. |
| `AE_ATTENDANCE_TYPE_CODE` | `department_type` | This describes the department. `attendance_category_code` answers a different question. |

Use `sum(attendance_count)` for the local measure that excludes historical
streaming records also counted at a co-located emergency department. It can
give a lower total than the number of attendances in the table. Keep all
recorded attendances when reproducing a report that counted every visit.

For waits, use the submitted `duration_minutes` and `is_four_hour_breach`.
Calculating elapsed minutes from the old timestamps can put an attendance
on the other side of the four-hour threshold. Exactly 240 minutes is within
the standard. Missing duration gives an unknown breach status.

### Commissioner, geography and cost

| MAIN_DATA.ECDS | Use in OBT_ENCOUNTER_UEC | Why results can change |
| --- | --- | --- |
| `COMMISSIONER_CODE`, `COMMISSIONER_NAME` | `commissioner_code_at_event`, `commissioner_name_at_event` | MAIN_DATA removed every `00` in the first five characters of the service agreement code. dbt keeps the chosen code and prefers the national assignment method (CAM) when available. |
| `GP_CODE`, `GP_NAME` | `reg_practice_at_event`, `reg_practice_name_latest` | The submitted practice code stays the same. The national lookup supplies names missing from the NCL lookup. |
| `BOROUGH_GP_REG_NAME` | `reg_practice_health_borough_name_latest` | The latest WNL practice mapping replaces a mix of registration, residence and commissioner. |
| `BOROUGH_PATIENT_RESIDENT_NAME` | `residence_health_borough_name_at_event` | Residence uses the recorded area. MAIN_DATA could substitute the commissioner when the area lookup failed. |
| `LSOA`, `DEPRIVATION_DECILE` | `lsoa_11_at_event`, `deprivation_decile_at_event` | The old decile used IMD 2019. The new measure prioritises IMD 2025 on 2021 boundaries. |
| `BASE_COST`, `TOTAL_COST` | `national_tariff`, `cost` | MAIN_DATA added the market forces adjustment to tariff. The SUS final price already includes it. Prices agreed on matched attendances. Do not apply the adjustment again. |
| `IS_PBR` | No direct equivalent | The old flag tested whether the tariff description was `MAND`. Inverting `is_national_tariff_excluded` does not reproduce it. |

Check commissioner filters against `commissioner_source_at_event`. Even
service agreement (DSCRO) codes can change because the old query stripped
zeros. In 2025/26 the same visits moved between commissioners with their costs,
even where the provider totals agreed.

For practice neighbourhood use `reg_practice_neighbourhood_name_latest`.
The old `PRACTICE_NEIGHBOURHOOD_NAME` preferred the PDS practice. The new
field uses the submitted practice. It cannot replace
`NEIGHBOURHOOD_OF_RESIDENCE_NAME`, which has no direct equivalent here.

Keep an unknown group for missing boroughs. A null can mean the area lies
outside local coverage. For deprivation trends, recalculate the whole series
on one basis. Where a 2021 decile is missing, dbt uses the 2011 area's
successors only if they all have the same decile. It then falls back to a
valid SUS decile. SUS does not specify the release for `imd_at_event`.

### Clinical fields

| MAIN_DATA.ECDS | Use in OBT_ENCOUNTER_UEC |
| --- | --- |
| `DIAGNOSIS_CODE` or `AE_DIAGNOSIS_CODE` | `primary_diagnosis_code_snomed` |
| `AE_INVESTIGATION_CODE` | `primary_investigation_code` |
| `AE_TREATMENT_CODE` | `primary_treatment_code` |
| `AE_CHIEF_COMPLAINT_CODE` | `chief_complaint_code` |
| `AE_REFERRAL_SOURCE_CODE` | `attendance_source_code` |
| `AE_DISCHARGE_DESTINATION_CODE` | `discharge_destination_code` |

Both old diagnosis fields held SNOMED CT. Filtering on
`primary_diagnosis_code_icd10` instead can drop diagnoses with no mapping.
Group by code because preferred terms can differ from the old fully specified
names. The old `PROCEDURE_CODE` was blank.

For a treatment or investigation anywhere in the attendance, search
`REPORTING.ACUTE.FCT_SUS_UEC_CLINICAL_CODE` by `code_type` and `snomed_code`.
The attendance table shows only the first of each. The code table also
includes comorbidities and findings. It does not contain investigation results.

**Existing dbt users** should change `duration` to `duration_minutes`, `acuity`
to `acuity_code`, `primary_treatment` to `primary_treatment_code` and
`primary_investigation` to `primary_investigation_code`. Use `cost` in place of
`national_tariff_final_price`. The separate `mff_factor` and `mff_adjustment`
columns are being removed.

## IP_DIAGS and OP_DIAGS

Use `REPORTING.ACUTE.FCT_SUS_DIAGNOSIS`. Select `source = 'SUS_APC'` for
inpatient spells or `source = 'SUS_OP'` for outpatient appointments.
`SUS_ECDS` retains the submitted SNOMED CT code alongside any ICD-10 mapping.

| MAIN_DATA | Use in FCT_SUS_DIAGNOSIS |
| --- | --- |
| `PRIMARYKEY_ID` | `visit_occurrence_id` within the selected source |
| `DIAG_CODE_1` to `DIAG_CODE_52` | `diagnosis_code` at `code_position`. In APC the position restarts for each `episode_number`. |
| `ALL_DIAGS` | Filter `diagnosis_code` directly. Count distinct visits for a flag. |
| `COUNT_DIAG_CODES` | `count(distinct diagnosis_code)` per source and visit |

IP_DIAGS selected only episodes flagged as dominant. A diagnosis recorded
elsewhere in the spell can now trigger an avoidable admission flag. Position
1 on each episode and the spell grouper's primary diagnosis are different
concepts. Use the spell table for the grouper value.

Check exact-match lists. MAIN_DATA kept submitted ICD-10 strings. dbt
standardises them, for example `E119` becomes `E11.9`, and strips trailing
padding. Several submitted variants can become one distinct code.

## IP_PROCS and OP_PROCS

Use `REPORTING.ACUTE.FCT_SUS_PROCEDURE` with the same source filters.

| MAIN_DATA | Use in FCT_SUS_PROCEDURE |
| --- | --- |
| `PRIMARYKEY_ID` | `visit_occurrence_id` within the selected source |
| `PROC_CODE_1` to `PROC_CODE_52` | `procedure_code` at `code_position` and, for APC, `episode_number` |
| `ALL_PROCS` | Filter `procedure_code` directly. Use `procedure_date` for the recorded date. |
| `COUNT_PROC_CODES` | `count(distinct procedure_code)` per source and visit |

IP_PROCS kept procedures on dominant episodes only. dbt includes each
recorded OPCS-4 position on every episode. A repeated procedure can add
positions without increasing the distinct code count. A missing procedure
date remains unknown. The spell's admission date is not a substitute.

`IP_PROCS.PROC_CODE_1` was the first procedure on a dominant episode.
`IP.PROCEDURE_CODE` was the first four characters of the spell grouper's
dominant procedure. These can differ. Use the spell table when the report
needs the grouper result.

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
