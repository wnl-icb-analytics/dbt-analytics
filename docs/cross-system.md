[Reporting schemas](README.md)

# Activity across services in `REPORTING.CROSS_SYSTEM`

A person can see their GP, attend A&E and go into hospital in the same
month. The monthly activity table puts those counts side by side. If you
need to know which happened first, use the event history. If you need to
include people who received no care, start with the population.

## People, including those with no recorded activity

`obt_person_activity` starts with [the WNL population table](population.md).
It keeps one row per `sk_patient_id` and adds recent activity totals
from [hospital care](acute.md) and [general practice](olids-activity.md).
To restrict the figures to current residents or registered patients,
use `sk_patient_id` to find the relevant flag in
`REPORTING.POPULATION.dim_person_demographics_basic`. The activity
table itself includes people who are no longer local.

Where a summary is missing the count becomes zero. This matters most for
GP appointments. The GP data cover North Central London, so a zero for
someone registered in North West London tells you very little about
their use of general practice.

## Activity by month

`fct_person_activity_by_month` goes back to the individual service records.
It includes community and mental health care as well as GP appointments
and hospital activity. Each row covers one person and one month,
labelled with the first day of the month in `activity_month`.
People can have gaps in their history.

An admission on 30 April followed by discharge on 3 May adds one to
`ip_encounters` in April. The length of stay and costs can contribute to
both months. A month with time in hospital and no admission is quite possible.

For a chart of recent activity, `fct_person_recent_activity_trajectories`
uses 18 complete months and fills gaps with zeros. It covers GP, A&E,
inpatient and outpatient care for living people currently resident or
registered locally. It keeps all 18 values together on one row per person.

## The order of events

| Table | What appears in the history |
|---|---|
| `fct_person_healthcare_event` | Steps in care, such as a referral update, an appointment booking or arrival at A&E |
| `fct_person_clinical_record` | Clinical entries, such as diagnoses, observations and medication orders |

The same visit can leave several entries in each history. Use
`source_model_name`, `source_record_type` and `source_record_id` to trace
an entry back to the service that supplied it. Two entries on the same
day for the same person can be unrelated. Where there is a recorded link,
such as [a referral reference on a hospital record](ers.md#links-to-gp-and-hospital-records),
use that link.

Both histories keep records with missing dates or no link to a person.
`dq_person_activity_coverage` shows how often this happens in each source.
For GP records the [secondary use check](layers.md#using-gp-data-for-reporting)
uses the OLIDS identifier in `source_person_id`. Other sources have their
own rules. See the [event and clinical record definitions](model_documentation/longitudinal-activity.md)
for details.
