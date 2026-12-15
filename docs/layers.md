[Reporting schemas](README.md)

# Finding your way around Snowflake

Take `REPORTING.ACUTE.OBT_ENCOUNTER_OP`. In Snowflake, open the
**database** `REPORTING`, then the **schema** `ACUTE`, then the
**table** `OBT_ENCOUNTER_OP`. A schema groups related tables.
Here you'll find outpatient attendances alongside hospital admissions
and A&E visits.

The project calls each dataset it builds a *model*. Search for
[the model name](https://dbt-onboarding.vercel.app/models) without the
database or schema to find the individual fields. Snowflake usually shows
names in capitals. The guides use `obt_encounter_op` for the same table.

## Following one appointment

An outpatient appointment can appear in several tables. Each tells you
something different about it.

| In `REPORTING.ACUTE` | What happens if the hospital cancels the appointment? |
|---|---|
| `obt_appointment_op` | The appointment stays in the diary with its cancellation recorded. |
| `obt_encounter_op` | There's no attendance for that appointment. |

The two tables use the same appointment reference (`visit_occurrence_id`).
That tells you whether a particular appointment led to an attendance.
The patient reference (`sk_patient_id`) answers a different question.
It links all the appointments for one person, including any they attended
on other days. The [hospital guide](acute.md) explains the records for
A&E and admissions too.

## The layers behind a report

The layer tells you how far the data have been prepared. A waiting list
shows why that matters.

| Where to look | What you'll find |
|---|---|
| `STAGING` | The records each source supplied, with fields put into a consistent format. A weekly submission can include people who also appeared last week. |
| `MODELLING` | Work the reporting tables share. For instance, `WAITING_LISTS.int_wl_current` selects the latest week and works out how long each pathway has been open. |
| `REPORTING` | Tables for analysis. In [waiting lists](waiting-lists.md) you can see how many open pathways each person has or how many each provider is managing. |
| `REFERENCE` | [Shared codes and descriptions](model_documentation/reference-catalogue.md), such as the names behind organisation codes and clinical terms. |

## Reproducing a dashboard figure

A dashboard can use a narrower population than the tables in `REPORTING`.
For example, the NICE Indicator Explorer shows how many eligible patients
met a measure of care.

1. In `REPORTING.OLIDS_DEFINITIONS`, `def_indicator` explains the measure.
   Its `indicator_id` follows the measure through the other tables.
2. In `REPORTING.OLIDS_MEASURES`, `fct_person_nice_indicator_status`
   records the result for each eligible person. A person can qualify
   for several [measures](olids-registers.md).
3. The Explorer checks who can be included, then groups the results.
   Its table is `nice_indicator_explorer_achievement` in
   `PUBLISHED_REPORTING__SECONDARY_USE.OLIDS_NICE_INDICATOR_EXPLORER`.
   Choose a reporting date and indicator. Use `breakdown` set to `Total`
   for practice totals. Adding the age groups to the total would count
   the same patients again.

`REPORTING.SEMANTIC.sem_olids_nice_indicators` is a separate way to
explore the person results by characteristics such as age. It draws on
the person results and demographics directly, so it doesn't inherit the
Explorer's population checks.

## Using GP data for reporting

For secondary use, such as planning services, the OLIDS table
`REPORTING.OLIDS_PERSON_STATUS.dim_person_secondary_use_allowed` identifies
people who can be included after national and Type 1 opt-outs. The Explorer
checks `person_id` against this list before it counts patients. Once the
data are reduced to practice totals, you can't remove individuals.

Check the population rules for the particular report you're using.
For example, `covid_flu_dashboard_base_secondary_use` has a specific
approval for the COVID and flu dashboard. It doesn't apply those opt-outs.
Use it only for that dashboard. The database name alone doesn't tell you
which checks have run.
