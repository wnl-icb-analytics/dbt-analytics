[Reporting schemas](README.md)

# People and practices in OLIDS

The One London Integrated Data Set (OLIDS) brings together GP records.
The practices covered here are in North Central London. For the wider
West and North London population, use [residents and registered patients](population.md).

When someone moves practice, their new practice can give them a new
`patient_id`. OLIDS links the records under a single `person_id`. This
is the number to follow between the GP tables in `REPORTING`.

## Today's practice list

Start in `OLIDS_PERSON_STATUS` with `dim_person_active_patients`. Each
person appears once, against their most recent current registration
(`current_practice_code`). The list excludes people recorded as dead
and test patients.

Use `person_id` to find the same person in `OLIDS_PERSON_DEMOGRAPHICS`.
The two tables here have wider coverage than the practice list.

- `dim_person` brings together linked patient records, including people
  for whom there is little other information.
- `dim_person_demographics` gives the latest available details, including
  the borough of the practice (`borough_registered`) and the person's
  home (`borough_resident`). It needs registration history and enough
  information about birth to estimate age. It keeps former patients too.

If you're adding details to a practice list, keep people whose details
are missing. Otherwise a breakdown by age can give a smaller total than
the list you started with.

For planning and reporting with GP data, also check
[who can be included for secondary use](layers.md#using-gp-data-for-reporting).
The practice list alone cannot tell you this.

## A change of practice

In `OLIDS_ORGANISATION`, `dim_person_current_practice` gives the current
practice. In `dim_person_historical_practice` each period of registration
has its own row. Someone who left a practice and later returned can have
two rows for the same practice. Check `registration_start_date` and
`effective_end_date` to see which period covers a visit.

For the person's circumstances on a particular date, use
`OLIDS_PERSON_DEMOGRAPHICS.dim_person_demographics_historical`.
Each period runs from `effective_start_date` up to, but excluding,
`effective_end_date`. A blank end date means the period is still open.
`is_current` marks the last period kept, even if it has ended. The table
tracks changes in registration and ethnicity. It uses the current address,
so it cannot tell you where someone lived at every visit.

## Practice populations by month

In `OLIDS_PERSON_DEMOGRAPHICS`, `fct_person_months_active` covers the
last 60 complete months. `analysis_month` labels each month with its first
day. Someone who left on 12 April still has an April row because they were
registered for part of the month.

`OLIDS_PERSON_ANALYTICS.person_month_analysis_base` also looks for
registration during the month. It needs a demographic record covering
the last day and includes conditions active at any point in the month.
Here `analysis_month` is **30 April**, while the first table uses **1 April**.
Match the month and year as well as the person. Matching the exact dates
would miss every April record.

The [monthly registers](olids-registers.md#earlier-months) and
[population segments](segmentation.md) look at who was alive and
registered at month end. Someone who left on 12 April and didn't
re-register by 30 April won't count in that month's active population.

## Linking to other services

Use `sk_patient_id` in the demographics table for links to [other services](cross-system.md).
Some people have no link, and more than one OLIDS person can share a link.
Check how many people match before adding GP details to hospital activity.
A field called `person_id` outside OLIDS may use a different numbering system.
