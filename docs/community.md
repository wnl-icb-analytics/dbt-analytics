[Reporting schemas](README.md)

# Community services

`REPORTING.COMMUNITY` holds the Community Services Data Set (CSDS). It covers
services such as district nursing, physiotherapy, health visiting and school
nursing. Care can last for years, with long gaps between contacts. A referral
can stay open throughout that time, even when the team has no appointment
planned for the next month.

Start with `fct_csds_referral_summary` to see how people come into a service
and what care follows. Each row describes one referral. Alongside the reason
and date received, it shows the first attended contact, how many teams were
involved and separate totals for attendances, missed appointments and cancellations.
Referrals with no contacts appear here too.

The summary uses the latest information available about each referral.
Selecting referrals received in a financial year gives you their subsequent
care, including contacts after the year ended. If you need the work teams
carried out during that year, start with the contacts instead.

Local providers also deliver care for other areas. Both tables have an
`is_wnl_commissioner` field for care commissioned by West and North London.
Where someone lives is a separate question.
Before mid-2019 some providers recorded themselves as commissioner, so this
field can miss local activity in earlier years.

## Teams and the care they deliver

Several teams can share a referral. In `fct_csds_referral_service`, each team
has its own record against the same `referral_id` as the summary. One team
can reject or close its part while another continues to provide care.

`fct_csds_care_contact` also carries `referral_id`. Each row describes a
contact, including missed and cancelled appointments. Use `care_contact_date`
and `is_attended` for care delivered during a particular period. The contact's
`service_or_team_type_name` describes the team that provided the care where
known. If the contact lacks that detail, the table can use the referral's
team type when all its teams agree. The field
`service_or_team_attribution_basis` tells you which happened.

For the work recorded within a contact, follow `referral_contact_id` into
`fct_csds_care_activity`. Providers can reuse `contact_id` on other referrals.
An activity keeps the details the provider sent with it, so its contact date
can differ from a later correction in the contact table.

## Caseload over time

Providers report open referrals each month. In `fct_csds_referral_period`,
the same `referral_id` can appear in several months. Choose the month end in
`reporting_period_end_date` and use `is_recorded_open_at_period_end` to see
the caseload then. Attendance only appears once both the contact date and
the month that reported it have passed. Providers can revise past months.

`fct_csds_current_caseload_referral` shows open referrals in the latest
month across the dataset. Providers that have fallen behind will be absent.
Check their reporting dates in `dq_csds_provider_submission` before
interpreting a fall in caseload. The referral summary can still show an open
referral for a provider up to three months behind.

For the distinction between open referrals, waits and urgent response times,
see the [CSDS overview](model_documentation/csds-domain-overview.md). The
[referral and contact notes](model_documentation/csds-referrals-contacts.md) explain changes in
identifiers and service codes.

## Adult social care

Councils report the support they provide separately. In
`REPORTING.ADULT_SOCIAL_CARE`, `fct_person_asc_service_recent` brings
the types of service and reasons for support together on one row per
`sk_patient_id`. That lets you compare people receiving support with
the [wider population](population.md). It doesn't give a count of visits.

The table takes each council's latest submission, provided the reporting
period ended within the past 18 months. Check `reporting_period_end_date`
before comparing boroughs. The figures still await council review.
