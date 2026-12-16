# SUS Models

Models built from **SUS** (Secondary Uses Service) data — the national activity feed for secondary care. Three dataset types flow through three layers (staging → modelling → reporting).

## Dataset types

| Type | Meaning | Grain |
|------|---------|-------|
| **APC** | Admitted Patient Care (inpatient) | Spell / episode |
| **AE / ECDS** | Emergency Care (A&E attendances) | Attendance |
| **OP** | Outpatient | Appointment |

## Staging — `models/staging/commissioning/sus/`

Clean, deduplicated pass-throughs of the raw SUS tables. One row per record of the named grain.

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

**OP**
- `stg_sus_op_appointment` — one row per outpatient appointment
- `stg_sus_op_appointment_clinical_coding_diagnosis_icd` — ICD-10 diagnoses per appointment
- `stg_sus_op_appointment_clinical_coding_procedure_opcs` — OPCS-4 procedures per appointment
- `stg_sus_op_appointment_commissioning_grouping_unbundled_hrg` — unbundled HRGs per appointment

## Modelling — `models/modelling/acute/` and `models/modelling/population/demographics/`

The encounter models describe activity. The demographic model describes patients.

**Encounters** (`encounters/`)
- `int_sus_apc_encounter` — event history per admission spell (demographics, specialty, HRG, cost)
- `int_sus_op_appointment` includes all appointments. `int_sus_op_encounter` keeps those with attendance code 5 or 6.
- `int_sus_uec_encounter` — event history per A&E attendance (chief complaint, acuity, SNOMED→ICD-10 mappings)

**Demographics** (`demographics/`)
- `int_person_pmi_dataset_sus` — one row per patient (gender, DOB, ethnicity, LSOA, GP practice)

## Reporting — `models/reporting/acute/`

For individual codes, filter by source and join on `visit_occurrence_id`.
Each recorded position has its own row. Count distinct visits to count activity.

- `fct_sus_diagnosis` holds ICD-10 diagnoses for APC and OP and SNOMED CT diagnoses with ICD-10 mappings for ECDS.
- `fct_sus_procedure` holds OPCS-4 procedures for APC and OP.
- `fct_sus_uec_clinical_code` holds ECDS investigations, treatments, comorbidities and coded findings.
- `fct_sus_hrg` holds core and unbundled HRGs for each APC episode and OP appointment.

For APC diagnoses and procedures, `is_primary` flags position 1 within each
episode. A spell can have several primary codes. For OP it flags position 1
within the appointment. For ECDS diagnoses it follows the submitted flag.

Use `obt_encounter_apc` for the spell grouper's primary diagnosis and dominant
procedure. The dominant procedure may be secondary on every episode or include
a combination of codes. Keep the full grouper value.

See the [SUS unified extract specification](https://digital.nhs.uk/services/secondary-uses-service-sus/secondary-uses-services-sus-sus-replacement)
and [NHS England's grouping logic](https://digital.nhs.uk/services/national-casemix-office/the-why-what-and-how-of-casemix/the-casemix-companion/grouping-logic).

Person-level rolling-window summaries (one row per patient).

- `fct_person_sus_apc_recent` — recent inpatient spell counts + length of stay (12/3/1-month)
- `fct_person_sus_op_recent` — recent outpatient appointment counts (12-month: attendances, first attendances, specialties, providers)
- `fct_person_sus_uec_recent` — recent A&E attendance counts (12-month: illness/injury/Type 1)

## Lineage

```
raw_sus_{apc,ae,op}_*  →  stg_sus_*  →  int_sus_*  →  fct_person_sus_*_recent
```

The four code tables read staged SUS records and attach dictionary descriptions
in reporting. They retain codes without a dictionary match.
