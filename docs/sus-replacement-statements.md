# Moving SUS reports off MAIN_DATA

Draft for analyst review. The changes in [#1630](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1630)
and [#1626](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1626) still need
production checks. Keep using the current reports until the table owner signs off
the replacement and the team confirms a cutover date.

## ECDS attendances

Use `REPORTING.ACUTE.OBT_ENCOUNTER_UEC` for one row per emergency care
attendance. Count rows for recorded attendances. For the operational measure,
sum `attendance_count`, which excludes specified site and discharge combinations.
Check which measure the old report used before comparing totals.

Financial year and month follow arrival, even when departure falls in the next
period. The week ends on Sunday. The commissioner comes from the national
assignment method (CAM) when available, otherwise the service agreement
(DSCRO). Group by `commissioner_source_at_event` when investigating a change
in commissioner totals. Use the residence health borough for where someone
lived and the practice health borough for where they were registered.

Existing dbt queries will need four name changes.

| Previous column | New column |
| --- | --- |
| `duration` | `duration_minutes` |
| `acuity` | `acuity_code` |
| `primary_treatment` | `primary_treatment_code` |
| `primary_investigation` | `primary_investigation_code` |

Use `cost` in place of `national_tariff_final_price`. The SUS final price
already includes the Market Forces Factor. The separate `mff_factor` and
`mff_adjustment` columns are being removed.

The attendance shows the primary diagnosis and first investigation and treatment.
For every recorded code, use the diagnosis table below and
`REPORTING.ACUTE.FCT_SUS_UEC_CLINICAL_CODE`. The latter includes comorbidities and
coded findings. An investigation code records the investigation, not its result.

## IP_DIAGS and OP_DIAGS

Use `REPORTING.ACUTE.FCT_SUS_DIAGNOSIS`. Filter `source` to `SUS_APC` for spells
or `SUS_OP` for outpatient appointments. `SUS_ECDS` retains the submitted SNOMED CT
code even when the dictionary has no ICD-10 mapping.

Filter `diagnosis_code` directly instead of searching a joined string or checking
numbered columns. Each recorded position has its own row. The inpatient feed
covers every episode in the spell, so an avoidable admission flag can now find a
diagnosis outside the dominant episode. There is no 52-column limit.

Count distinct `visit_occurrence_id` within a source to count affected spells or
appointments. A diagnosis can recur on several episodes. For primary diagnosis
reports, use the spell table when you need the SUS grouper value. It can differ
from all the submitted episode codes.

## IP_PROCS and OP_PROCS

Use `REPORTING.ACUTE.FCT_SUS_PROCEDURE` for OPCS-4 procedures. Select
`SUS_APC` or `SUS_OP` as above. Filter `procedure_code` and use `procedure_date`
for the recorded procedure date. A missing procedure date does not mean the
procedure happened on the admission date.

Inpatient procedures include every episode, including repeats, without a
positional limit. Count rows to count recorded positions. For the number of
spells with a procedure, count distinct spells. The dominant procedure on the
spell is a grouper output and may have no matching episode row.

For either code table, join on `visit_occurrence_id` after selecting the source.
Join to `OBT_ENCOUNTER_OP` for attended appointments or `OBT_APPOINTMENT_OP`
for all appointments. To reproduce a discharge-based inpatient financial year,
use `end_date` on `OBT_ENCOUNTER_APC`. The code tables carry the activity
start date. Reduce codes to one row per visit before summing activity costs.
Joining diagnoses directly to procedures multiplies rows.

For core and unbundled HRGs, use `REPORTING.ACUTE.FCT_SUS_HRG`. An unbundled
HRG can describe a separately priced part of care such as imaging. It is not
an additional attendance.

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
| ECDS | To confirm | Pending | Pending |
| IP_DIAGS | To confirm | Pending | Pending |
| OP_DIAGS | To confirm | Pending | Pending |
| IP_PROCS | To confirm | Pending | Pending |
| OP_PROCS | To confirm | Pending | Pending |
