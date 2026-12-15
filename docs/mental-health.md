[Reporting schemas](README.md)

# Mental health services

`REPORTING.MENTAL_HEALTH` brings together community care and hospital stays
recorded in the Mental Health Services Data Set (MHSDS). A referral can run
through a period of community support, a hospital admission and further care
after discharge. The hospital discharge date ends the stay. The referral
has its own discharge date.

Start with `fct_mhsds_referral_summary` for an overview of care following
each referral. It includes the referral reason, time to first attendance,
team involvement, work carried out without the patient present and recorded
hospital stays. Each referral appears once, even when several teams provide
care. The summary covers the available history of that referral.

## Following a referral

In the summary, `source_record_id` identifies the referral. The contact and
hospital tables call that same identifier `referral_source_record_id`.
Their own `source_record_id` identifies a contact or hospital stay. Using
`person_id` alone would mix care across a person's different referrals.

For activity during a particular month, use `fct_mhsds_care_contact_mhs201`.
The suffix MHS201 identifies the part of the national dataset that records
contacts. Use `care_contact_date` for the date of the appointment and
`is_attended` for attendance. The table keeps contacts even when the
corresponding referral is missing. Those contacts cannot appear in a
referral's summary.

## Hospital admissions and time in hospital

`fct_mhsds_hospital_provider_spell_mhs501` holds the admissions and discharges
that providers reported. A spell is a continuous stay with one provider.
A transfer between wards can happen within that stay. To follow ward moves,
match the spell's `source_record_id` to
`hospital_provider_spell_source_record_id` in `fct_mhsds_ward_stay_mhs502`.

For time spent in hospital, use `fct_mhsds_inpatient_occupancy`. It uses
the same link back to the spell. Where stays overlap, it can set aside a
stay contained within another or end an earlier stay at the next admission.
`occupancy_end_reason` explains how the table arrived at the end date.
The provider's original discharge date remains available separately.

A missing discharge date alone gives little indication of who is still in
hospital. `fct_mhsds_current_inpatients` keeps open stays that survive the
overlap checks and appeared within two months of the latest month of hospital
spell data. Its evidence date can differ from the latest referral month.

## Looking back at the caseload

Providers submit monthly updates and can correct earlier information.
`fct_mhsds_referral_period_mhs101` shows each referral as reported for each
accepted period. Choose a `reporting_period_end_date` and look for
`is_recorded_open_at_period_end`. This includes referrals already received
with no rejection or discharge by that date, even before first attendance. Check
`dq_mhsds_provider_submission` for gaps before comparing services over time.

The [reporting guide](model_documentation/mhsds-domain-models.md) covers ward capacity, leave
and legal status. The [clinical records guide](model_documentation/mhsds-clinical-records.md)
explains how diagnoses and assessment responses relate to care.
