[Reporting schemas](README.md)

# GP appointments, access and clinical records

OLIDS holds several views of the same work in general practice. The access
figures describe a practice's service each month. The appointment diary
shows individual slots. The clinical record also covers work outside the
diary. A practice can receive a test result or issue a prescription without
an appointment.

## Practice access

In `REPORTING.OLIDS_GP_ACCESS`, the practice is the organisation that
supplied the appointment record. The month is when the appointment was due.
The tables cover care-related appointments over 60 months ending in the
latest scheduled month in the data. They exclude administrative staff roles
and slots with status code 0.

For secondary use, check that the required patient opt-outs have been
applied before totals are calculated. The monthly access tables have no
patient identifiers to apply them afterwards.

`fct_gp_appointments_by_mode` breaks each practice's month down by contact
method and staff group. It shows total appointments, attendances and missed
appointments separately. The total can include other statuses.
`fct_gp_dna_rate` uses only appointments marked as attended or "did not
attend" to calculate the percentage missed.

The access measures look at attended appointments with a recorded booking
time. `fct_gp_urgent_same_day_access` compares the booking day with the
scheduled day for urgent slots. `fct_gp_routine_7day_access` and
`fct_gp_routine_14day_access` measure the gap in calendar days for routine
slots. These figures cannot tell you when the patient first sought help.

## The appointment diary

`REPORTING.OLIDS_APPOINTMENTS` covers a wider set of slots, including future,
blocked and administrative appointments linked to a patient.
`fct_gp_appointment` has one row per appointment. It shows the scheduled
time (`scheduled_at`), the practice's latest recorded status
(`source_status_name`), the practitioner and the contact method.

`fct_gp_appointment_booking` contains only appointments with a booking time
(`booked_at`). Use it to study when and how people booked. The same
`appointment_id` takes you back to the diary. Changes can replace an earlier
booking, so you cannot reconstruct every cancellation or rebooking.

## Following care across the record

In `REPORTING.OLIDS_HEALTHCARE_EVENTS`, `fct_gp_healthcare_event` puts bookings,
slots and [coded referrals](model_documentation/gp-referral-requests.md) in one timeline.
Follow a person across practices with `person_id`. The practice's
`patient_id` can change. Check `event_type` before interpreting a date.
A booking and its slot share an `appointment_id` but appear separately.
A referral links to its clinical entry through `clinical_record_id`.

`REPORTING.OLIDS_CLINICAL_RECORDS` holds `fct_gp_clinical_record`, which
brings together [observations](model_documentation/olids-observation-provenance.md) and medication
orders. Use `clinical_record_date` for the date of the clinical event and
`date_recorded` for when someone entered it. Check `clinical_date_precision_name`
before assigning a day. Some entries give only a month or year.

To find entries linked to an appointment, use
`fct_gp_appointment_clinical_record` in `OLIDS_APPOINTMENTS`. It pairs
`appointment_id` with `clinical_record_id` where the practice recorded a link.
Matching on person and day alone can attach unrelated entries to the visit.
One appointment can have several links, and a link alone cannot establish
attendance. See the [appointment and clinical record notes](model_documentation/olids-appointments.md).
