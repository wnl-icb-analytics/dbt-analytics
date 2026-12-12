[Reporting schemas](README.md)

# Population segments and risk scores

A population segment groups people with similar care needs. In
`REPORTING.SEGMENTATION` a person can meet several criteria but is
assigned to just one of eight segments. The underlying criteria stay
visible, so you can also find everyone who meets a particular rule.

## How a person gets a segment

`fct_person_segment` starts with [OLIDS demographics](olids-people.md).
Keep `is_active` set to true for the current GP population.
`ltc_list` and `ltc_count` describe the long-term conditions used in
the assessment. The [registers](olids-registers.md) supply information
on conditions, while records of service use help identify complex needs.

The highest numbered segment that applies takes priority. An adult who
meets the complexity criteria and is on the palliative care register
will have `is_complex_adult` marked true. Their `segment_name` will be
"End of Life" (segment 8), which takes priority over "Adults with
Complexity" (segment 7).

Use `segment_name` for a breakdown that adds up to the whole population.
For the reasons someone meets the complexity criteria, follow `person_id`
into `fct_person_complex_adults` or `fct_person_complex_children`.
These tables can include people assigned to another segment.

`fct_person_segment_by_month` gives the position at each of the last 60
complete month ends. Choose one `end_date`. Inactive people have a blank
segment. Gaps in community data before December 2023 can make the number
of children with complex needs look lower in those months.

## Frailty and other scores

Two tables can give different answers about frailty for the same person.

- In `REPORTING.OLIDS_DISEASE_REGISTERS`, `fct_person_frailty_register`
  gives the latest frailty severity coded in the GP record, at any age.
- In `REPORTING.RISK_STRATIFICATION`, `fct_person_efi2` calculates the
  electronic Frailty Index 2 for living people who could be at least 65.
  Only the month of birth is known, so some may still be 64. Check current
  registration separately. Having a score doesn't put a person on the register.

In the same risk schema, `dim_person_ccms` gives a
[Cambridge Multimorbidity Score](model_documentation/ccms_overview.md).
Conditions carry different weights, so two people with the same number
of conditions can have different scores.

For emergency admission risk, `STAT_MODELS.QADMISSIONS.qadmissions_predictions`
also keeps people for whom it couldn't calculate a score. Check `is_scored`
before interpreting a missing result. The [QAdmissions notes](model_documentation/qadmissions_input_features.md)
describe the information needed to calculate it.

## Myria patient and comparison groups

The two lists in `REPORTING.MYRIA` use recorded conditions and unplanned
hospital admissions. You can't recreate them by choosing a population
segment or a cut-off on a risk score.

`fct_person_myria_high_risk_patients` covers people registered in Barnet
or Enfield with a qualifying admission at Barnet Hospital.
`fct_person_myria_control_group` looks across North Central London and
accepts admissions at any provider. It leaves out everyone already on the
first list. People in the comparison group can still have the same conditions.

Both lists use age at the most recent unplanned admission (at least 18).
For the admission counts, the discharge date must fall between 1 January
2025 and the end of the last complete month.
