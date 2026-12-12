[Reporting schemas](README.md)

# Care needs and gaps in care in `REPORTING.CLTCS`

The C-LTCS tables bring together information about adults registered
with practices in participating neighbourhoods. Some tables help teams
identify people who meet the programme criteria today. Others keep the
information needed to compare people at an earlier date.

## The neighbourhood population

`cltcs_practice_neighbourhood` lists the practices in each neighbourhood.
`cltcs_adult_population` gives one row per `sk_patient_id` for registered
patients who link to [OLIDS](olids-people.md) and turned 18 before the
start of the month.

Only some of those people qualify for case finding. Use
`is_case_finding_eligible` for that list. `applicable_cohort` tells you
which rule the practice uses. The original rule requires more than two
long-term conditions and a sign of complexity. Other practices use the
[Adults with Complexity criteria](segmentation.md).

## Reading the care record

`cltcs_gap_summary` brings together checks on disease control, monitoring
and treatment. It covers people who meet either set of criteria. To see
only those who meet the rule for their own practice, use the eligibility
field in the adult population table.

Use the OLIDS `person_id` on the population row to find the person's
summary and the underlying checks in `cltcs_gap_items`. Each item describes
one check that could be assessed using the GP record. Some come from
[NICE measures](olids-registers.md#following-a-measure-through-the-tables).
In the summary a blank `is_gap_` field means the check couldn't be
assessed. A false value means the check was met.

## Comparing people at an earlier date

`cltcs_population_monthly_capture` keeps the population for each month.
`cltcs_activity_monthly_capture` keeps the recent activity counts and
the [waiting list](waiting-lists.md) position when the monthly figures
were taken. Today's waiting list can't recreate last month's position.

`cltcs_monthly_covariates` brings the monthly population, scores and
activity together to find people with similar characteristics. This
table is still being tested. Its only configured comparison date
(`index_date`) is 1 September 2026. It doesn't yet give a monthly trend.
