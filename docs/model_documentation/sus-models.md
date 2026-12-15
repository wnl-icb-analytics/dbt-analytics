# SUS models

The Secondary Uses Service (SUS) supplies hospital activity data.
For help choosing what to count, start with
[hospital appointments, attendances and stays](../acute.md).

## Dataset types

| Type | Meaning | Grain |
|------|---------|-------|
| **APC** | Admitted Patient Care (inpatient) | Spell / episode |
| **AE / ECDS** | Emergency Care (A&E attendances) | Attendance |
| **OP** | Outpatient | Appointment |

## Staging in [models/staging/commissioning/sus](../../models/staging/commissioning/sus/)

Staging standardises the source records. The rules for repeated records vary
by model. For example, spells retain the latest version for each spell key,
while observations keep distinct source sequences even when values match.

**APC**
- `stg_sus_apc_spell` — one row per admission spell (locations, dates, diagnoses, procedures, HRG)
- `stg_sus_apc_spell_episodes` — one row per episode per spell (latest transaction wins)
- `stg_sus_apc_spell_episodes_clinical_coding_diagnosis_icd` — ICD-10 diagnoses per episode
- `stg_sus_apc_spell_episodes_clinical_coding_procedure_opcs` — OPCS-4 procedures per episode
- `stg_sus_apc_spell_episodes_commissioning_grouping_unbundled_hrg` — unbundled HRGs per episode

**AE / ECDS**
- `stg_sus_ecds_emergency_care` — one row per A&E attendance
- `stg_sus_ecds_clinical_diagnoses_snomed` — SNOMED diagnoses per attendance
- `stg_sus_ecds_clinical_investigations_snomed` — SNOMED investigations per attendance
- `stg_sus_ecds_clinical_treatments_snomed` — SNOMED treatments per attendance
- `stg_sus_ecds_clinical_coded_findings` — SNOMED coded findings per attendance
- `stg_sus_ecds_clinical_comorbidities` — SNOMED comorbidities per attendance
- `stg_sus_ecds_clinical_coded_observations` and
  `stg_sus_ecds_clinical_coded_scored_assessments` retain individual measurements and scores.

**OP**
- `stg_sus_op_appointment` — one row per outpatient appointment
- `stg_sus_op_appointment_clinical_coding_diagnosis_icd` — ICD-10 diagnoses per appointment
- `stg_sus_op_appointment_clinical_coding_procedure_opcs` — OPCS-4 procedures per appointment
- `stg_sus_op_appointment_commissioning_grouping_unbundled_hrg` — unbundled HRGs per appointment

## Modelling in [acute](../../models/modelling/acute/) and [demographics](../../models/modelling/population/demographics/)

Normalises the three dataset types into shared shapes: encounters, diagnoses, procedures, HRGs, demographics.

**Encounters** (`encounters/`)
- `int_sus_apc_encounter` — event history per admission spell (demographics, specialty, HRG, cost)
- `int_sus_op_appointment` includes outpatient appointments of any attendance status.
- `int_sus_op_encounter` keeps the attended appointments (codes 5 and 6).
- `int_sus_uec_encounter` — event history per A&E attendance (chief complaint, acuity, SNOMED→ICD-10 mappings)

**Diagnoses** (`diagnosis/`)
- `int_sus_apc_diagnosis` groups ICD-10 diagnoses by spell and code.
- `int_sus_op_diagnosis` — ICD-10 diagnoses for outpatient records
- `int_sus_uec_diagnosis` — A&E SNOMED diagnoses mapped to ICD-10

**Procedures** (`procedure/`)
- `int_sus_apc_procedure` / `int_sus_op_procedure` — OPCS-4 procedures
- `int_sus_uec_procedure` groups A&E investigations, treatments, comorbidities
  and findings by attendance, type and SNOMED code. Measurements and scores
  have separate reporting tables.
- `int_sus_apc_procedure_hrg` / `int_sus_op_procedure_hrg` — core + unbundled HRGs for commissioning

**Demographics** (`demographics/`)
- `int_person_pmi_dataset_sus` — one row per patient (gender, DOB, ethnicity, LSOA, GP practice)

## Reporting in [models/reporting/acute](../../models/reporting/acute/)

### Individual records

| Table in `REPORTING.ACUTE` | One row represents |
|---|---|
| `obt_encounter_apc` | One hospital spell, including open spells. Estimated discharge dates are separate from submitted discharge dates. |
| `obt_appointment_op` | One outpatient appointment, including cancellations and missed appointments. |
| `obt_encounter_op` | One attended outpatient appointment. |
| `obt_encounter_uec` | One ECDS attendance. Sum `attendance_count` for the local adjustment to historical streaming activity. |
| `fct_sus_uec_observation` | One observation sequence within an attendance. |
| `fct_sus_uec_scored_assessment` | One assessment sequence within an attendance. |

Use `visit_occurrence_id` to relate [measurements and scores](ecds-observations-and-assessments.md)
to their A&E attendance. Several measurements can refer to the same visit.

### Recent activity per person

These summaries use rolling periods ending on the build date. The most recent
weeks may be incomplete because SUS reporting takes time.

- `fct_person_sus_apc_recent` counts spells over 1, 3 and 12 months. The
  12-month length of stay counts overlapping days once. The summary uses
  imputed spell dates and excludes admission methods 2C, 82 and 31 from
  the spell counts.
- `fct_person_sus_op_recent` counts attendances over 1, 3 and 12 months.
  The 12-month appointment, specialty and provider counts include all statuses.
- `fct_person_sus_uec_recent` counts recorded attendances over 3 and 12 months,
  with separate illness, injury and Type 1 measures. It does not apply the
  `attendance_count` adjustment.

The spell and A&E summaries include people in `dim_person_demographics_basic`
with no qualifying activity. The outpatient summary requires an appointment
in the last 12 months. All three exclude missing patient keys and the unknown
key `1`.

## Lineage

```
stg_sus_op_appointment → int_sus_op_appointment → obt_appointment_op
                                               → int_sus_op_encounter → obt_encounter_op
                                               → fct_person_sus_op_recent
```

Clinical codes (ICD-10, OPCS-4, SNOMED) are extracted at staging and enriched
with vocabulary mappings in the modelling layer. HRG (tariff/commissioning)
codes are carried separately for commissioning analysis.
