[Reporting schemas](README.md)

# Long-term condition registers and measures of care

GP records contain diagnoses, prescriptions and test results. A register
uses those records to decide who meets the rules for a condition. A measure
can then use the register to identify people due a check and look for
evidence that the check took place.

## Registers and the practice population

`REPORTING.OLIDS_DISEASE_REGISTERS` holds individual registers and several
ways to look across them. Start with the individual register for details
specific to a condition. `fct_person_diabetes_register` gives the diabetes
type and diagnosis dates for each member. It includes people aged 17 or
over whose latest diagnosis has no later record of resolution.

Membership alone does not establish current registration. For a current
practice list, match `person_id` to `dim_person_active_patients` in
`REPORTING.OLIDS_PERSON_STATUS`. This gives the practice for people
currently registered and alive, excluding test patients.

The [condition definitions](model_documentation/olids_ltc_condition_definitions.md)
describe the 39 registers in `fct_person_ltc_summary`. Each row pairs a
person with a condition. To include people on none of these registers,
use `dim_person_conditions`. It has one row per person in the demographics
table and a column for each condition. Its `total_conditions` counts asthma
once even when a child appears on both asthma registers.

`fct_person_ltc_register_status` includes members and non-members for each
condition. It gives membership (`is_on_register`) and a separate age check
for calculating rates (`is_eligible_denominator`). The hypertension register
has no age limit, but the age rule for its rate starts at 18.

## Following a measure through the tables

In `REPORTING.OLIDS_DEFINITIONS`, look up the indicator in `def_indicator`.
The `description_long` field explains who qualifies and what counts locally.
Use `indicator_id` to find the same measure in `REPORTING.OLIDS_MEASURES`.

For the NICE diabetes urine test indicator (`IND111`),
`fct_person_diabetes_acr_ind111` checks active register members for a recorded
urine albumin-to-creatinine ratio test in the preceding 15 months. The
test counts even without a numerical result.
`fct_person_diabetes_nice_indicators` brings this evidence together with
other diabetes measures.

`fct_person_nice_indicator_status` gives the outcome for each eligible
person and indicator across clinical areas.
`fct_practice_nice_indicator_achievement` groups those results by practice,
indicator and reporting date. It gives the eligible population, the number
meeting the measure and the percentage. Register-only entries in the
[NICE catalogue](nice-indicators.md) have no achievement percentage.

## Earlier months

`fct_person_ltc_summary_by_month` gives membership at each of the last
60 completed month-ends for people alive and registered then. Select one
`condition_code`. To compare with `fct_person_nice_indicator_status_by_month`,
choose the indicator and match both the person (`person_id`) and the date
(`month_end_date` in the register and `reporting_date` in the results).
For practice totals, choose the corresponding `reporting_date` in
`fct_practice_nice_indicator_achievement_by_month`.

[Monthly membership](model_documentation/ltc-register-history.md) uses today's rules and
evidence known by each month-end. Corrections can change earlier figures.
For the sequence of recorded diagnoses and resolutions, use
`fct_person_condition_episodes` instead. Its dates describe the clinical
record and can differ from the dates someone qualified for a register.
