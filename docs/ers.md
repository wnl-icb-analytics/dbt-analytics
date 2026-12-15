[Reporting schemas](README.md)

# Referrals in `REPORTING.ERS`

The NHS e-Referral Service (e-RS) records what happens to a request.
It can record a referral, a request for advice or a request for triage.
Staff can change the service, book an appointment or cancel a slot while
the request keeps the same unique booking reference number (UBRN).

The three main tables give different views of that history. Use `ubrn_id`
to find the same request in each.

| Table | One row represents |
|---|---|
| `fct_ers_referral` | One request, summarised across all available actions |
| `fct_ers_referral_action` | One action on a request, including administrative updates |
| `fct_ers_appointment` | One planned slot for a request, service and scheduled time |

## The request and its history

Start with `fct_ers_referral` for a list of requests. The last recorded
service and provider come from the most recent action that named a service.
The latest action itself may be an administrative update. You cannot use
`latest_action_name` alone to decide whether someone is still waiting.

For new referrals, use `fct_ers_referral_action`. Find the earliest
"Referral Created" action (`action_code` 1422) for each request across the
full history, then use `action_at` to select the reporting period.
Some requests have no recorded creation action. Their first visible action
may come much later, so `first_observed_action_at` is a poor substitute.

To follow the sequence of actions, read them in `action_id` order.
Use `action_name` and `action_reason_name` together to see what happened.
The [validation notes](model_documentation/ers-analyst-validation.md) explain how local reports
count referrals received by each provider.

## Appointments and rebookings

Repeated updates for the same slot share an `appointment_id`. Changing the
service or scheduled time (`appointment_at`) creates another slot. Cancelled
slots remain in the history. `rel_ers_appointment_action` lists each slot's
`appointment_id` alongside every contributing `action_id`. Actions without a
scheduled time stay in the action table alone.

## Links to GP and hospital records

The [GP referral table](model_documentation/gp-referral-requests.md),
`REPORTING.OLIDS_REFERRALS.FCT_GP_REFERRAL_REQUEST`, includes referrals
identified through clinical codes. Only some have a booking reference.
Remove surrounding spaces and hyphens from `unique_booking_reference_number`
before comparing it with `normalised_ubrn` in e-RS. Both records must also
have the same known `sk_patient_id` to link them to a person.

`rel_ers_referral_acute_record` lists one match per request and
[hospital record](acute.md) sharing a booking reference. For person-level
analysis, keep only matches where `patient_key_agreement` is `agree`.
Use `acute_source` to choose the hospital table, then match
`acute_source_record_id` to its `visit_occurrence_id`.

| `acute_source` | Table in `REPORTING.ACUTE` |
|---|---|
| `sus_outpatient` | `obt_appointment_op` |
| `sus_admitted_patient` | `obt_encounter_apc` |

One request can match several records. The [link](model_documentation/ers-appointments-and-acute-links.md)
is to the request as a whole. It cannot tell you which e-RS slot someone
attended. Check the hospital's attendance record before counting a visit.
The [refresh notes](model_documentation/ers-referrals.md#refresh-and-source-replacement) explain
why a recent action may appear before the request summary catches up.
