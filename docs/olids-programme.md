[Reporting schemas](README.md)

# Vaccination and case finding in `REPORTING.OLIDS_PROGRAMME`

Programme tables take evidence in GP records and apply the rules for a
particular campaign or service. The date matters. The flu campaign keeps
the people who were registered during its reporting month. The case-finding
lists change as people join or leave practices and new results come in.

## Flu vaccination

Start with `fct_flu_uptake`. It brings together two parts of the GP record.

| Table | What it adds |
|---|---|
| `fct_flu_eligibility` | The reasons a person qualified for a campaign. Someone can qualify through both their age and a health condition. |
| `fct_flu_status` | Evidence of vaccination or a decline. Both can be recorded if someone changes their mind. |

The uptake table keeps the separate reasons for eligibility. A person who
qualifies twice can appear twice with the same vaccination. For overall
uptake, choose one `campaign_id` and keep `is_eligible` set to true.
Count each `person_id` once and work out what proportion have `vaccinated`
set to true. You can repeat this within each risk group, but the groups
overlap.

The table includes people who had a vaccination recorded even though
they didn't meet the eligibility rules. A vaccination takes priority over
a decline. A vaccination before the campaign started doesn't count towards
uptake. If you're using `fct_covid_flu_uptake`, choose `programme_type`
as well as the campaign.

## Finding patients for a long-term condition review

Case finding uses information such as blood pressure readings to identify
people who meet a programme's search criteria. Being picked up by a search
doesn't establish a diagnosis. The [condition registers](olids-registers.md)
have their own membership rules.

The LTC LCS case-finding tables use `person_id` to identify the same
person at different stages.

- `dim_ltc_lcs_cf_summary` shows the result of each search for every
  currently registered, living person. Many people meet none of the criteria.
- `fct_person_ltc_lcs_case_finding` keeps only people who meet at least
  one. A person can appear in several searches on the same row.
- `fct_ltc_lcs_person_dashboard` adds demographics and requires a
  current practice registration without an end date. The list can
  therefore be smaller than the case-finding group.

For the percentage picked up at each practice, `fct_ltc_lcs_practice_summary`
includes people who met none of the criteria in the practice total.
The patient list on its own leaves those people out.

`fct_person_ltc_lcs_risk_summary` describes people in the programme's
Model of Care and their risk groups. It can include people who have left
or died. It covers a different group from the searches above. Check the
[population rules for published dashboards](layers.md#using-gp-data-for-reporting)
before comparing figures.
