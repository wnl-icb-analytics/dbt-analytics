[Reporting schemas](README.md)

# Costs and the resource index

In `REPORTING.CROSS_SYSTEM` the monthly cost tables describe the care
that services provided. The resource index uses a year's costs to compare
groups of registered patients. It takes account of how long people were
registered, so someone who joined a practice in March contributes less
time than someone registered all year.

## Where the costs come from

`fct_person_cost_index_monthly` separates costs by month, service and
source. A single patient can have several rows in a month. Check
`cost_source` and `cost_basis` before adding amounts together.

| Source | What the amount represents |
|---|---|
| SLAM contract records | Agreed provider costs, including some payments covering a whole service |
| English Prescribing Dataset (EPD) | Reimbursed GP prescribing costs |
| Mental Health Services Data Set (MHSDS) | Estimates based on bed days and contacts |
| Community Services Data Set (CSDS) | Estimates based on contacts |

A payment covering the whole service may already pay for the contacts
priced separately in the estimates. Adding every row can count the same
care twice. The community and mental health feeds also include activity
outside West and North London (WNL).

For costs you can link to an individual, keep rows where
`is_patient_attributable` is true and `sk_patient_id` is present.
For organisation totals, `fct_cost_index_by_org_month` uses SLAM alone.
The [SLAM guide](slam-data-guide.md) explains how later submissions
replace earlier figures.

## Comparing registered populations

`fct_person_resource_index` covers the latest 12 months available across
all four sources. Each person registered in WNL during that period has
one row, including people who left or died.

- `actual_cost_12m` combines costs attributed to the person, including
  estimates for community and mental health care.
- `expected_cost_12m` uses the average WNL cost per registered month for
  people of the same age and sex, multiplied by the months registered.

For a group, divide the **total actual cost by the total expected cost**.
An index of 1.2 means the group cost 20% more than expected on this basis.
Averaging individual index values gives each person the same weight
regardless of their expected cost.

`fct_resource_index_by_ward` groups registered patients by home ward.
It can miss residents registered outside WNL. The WNL index excludes GP
appointments because coverage differs across London. The North Central
London version in `REPORTING.OLIDS_PERSON_ANALYTICS`,
`fct_person_resource_index_olids`, includes GP appointment costs.
