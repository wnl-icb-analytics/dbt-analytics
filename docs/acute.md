[Reporting schemas](README.md)

# Hospital care in `REPORTING.ACUTE`

Hospitals submit outpatient appointments, A&E attendances and hospital stays
separately to the Secondary Uses Service (SUS). An A&E attendance that leads
to admission appears in two places. The A&E record describes the time in the
department. The inpatient record describes the stay that follows.

| Table | One row represents | `start_date` means |
|---|---|---|
| `obt_appointment_op` | One outpatient appointment, including cancellations and missed appointments | Appointment date |
| `obt_encounter_op` | One attended outpatient appointment | Appointment date |
| `obt_encounter_uec` | One attendance in the Emergency Care Data Set (ECDS) | Arrival date |
| `obt_encounter_apc` | One hospital stay, called a spell, including stays still in progress | Admission date |

Within each type of activity, `visit_occurrence_id` identifies the record.
The same number in A&E and inpatient care does not link the two visits.
Use `sk_patient_id` to follow a person across services. Where this is missing,
the activity still counts, but you cannot tell whether it belongs to someone
you have already counted.

## Outpatient appointments and attendances

The two outpatient tables overlap. `obt_encounter_op` keeps the appointments
where `appointment_attended_or_dna` is 5 or 6, with the same
`visit_occurrence_id` as in `obt_appointment_op`. Adding the tables together
would count every attended appointment twice.

For a breakdown of cancellations and missed appointments, use
`appointment_attendance_outcome_desc` in `obt_appointment_op`. A booking
recorded in the [NHS e-Referral Service](ers.md) can help trace the request
but cannot establish attendance.

## A&E visits, measurements and scores

Count rows in `obt_encounter_uec` for recorded visits. For the local adjusted
total, sum `attendance_count`. It gives zero to selected historical records
where a visit could appear at both A&E and another service on the same site.

A visit can have several [measurements and scores](model_documentation/ecds-observations-and-assessments.md).
`fct_sus_uec_observation` holds one submitted measurement per row and
`fct_sus_uec_scored_assessment` holds one submitted score. Both link to
the A&E visit through `visit_occurrence_id`. To count visits with a score,
count each linked visit once. The [coverage review](ecds-measurement-review.md)
shows why a missing score alone cannot tell you whether staff assessed someone.

## Admissions and discharges

A change of consultant can start another episode within the same spell.
Count the spell once for admissions. Use `end_date` for recorded discharges.
Some closed spells lack a discharge date, so check `is_open_spell` before
classifying a stay as ongoing. `estimated_discharge_date` is a separate estimate.

## Recent activity per person

`fct_person_sus_apc_recent`, `fct_person_sus_op_recent` and
`fct_person_sus_uec_recent` summarise activity by `sk_patient_id` over
periods ending on the build date. The outpatient summary requires an appointment
in the past 12 months. The other two can include people with no activity.
For a fixed reporting period, use the individual records above.
The [SUS notes](model_documentation/sus-models.md) detail the periods and exclusions.
