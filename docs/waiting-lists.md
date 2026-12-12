[Reporting schemas](README.md)

# Waiting lists and cancer pathways

A referral can lead to a wait for treatment. The [e-Referral Service](ers.md)
records actions on the request. The Waiting List Minimum Data Set (WLMDS)
records pathways still open at a weekly census. A patient waiting for
treatment in two specialties can appear on both lists at the same time.

## The latest week in `REPORTING.WAITING_LISTS`

The four summaries use the same latest Sunday in the data. If one trust
has only supplied the previous week, its earlier figures don't carry
forward. Check which providers submitted before interpreting a fall.

| Table | What you can see |
|---|---|
| `fct_person_wl_current_count_total` | One person's total open pathways and how many providers and specialties are involved |
| `fct_person_wl_current_count_provider` | The same person's counts in separate columns for local NCL providers |
| `fct_person_wl_current_count_tfc` | Counts in separate columns by treatment function code (TFC), the specialty responsible for treatment |
| `fct_provider_wl_current_count_total` | All open pathways for each provider and site, including records with no patient identifier |

The first three tables have one row per `sk_patient_id`. In the first,
`wl_current_total_count` counts pathways. A person with two pathways may
be waiting for two different services. `same_tfc_multiple_providers_flag`
picks out people waiting for the same specialty at more than one provider.
That alone can't tell you whether the requests are duplicates.

The [modelling layer](layers.md) has the underlying pathway detail in
`MODELLING.WAITING_LISTS.int_wl_current`. `days_on_waiting_list` runs
from receipt of the request to the census. `days_until_future_appointment`
counts from today, so the two fields use different reference dates.

## Cancer waiting times

`REPORTING.CANCER__CWT_PATHWAY` follows cancer pathways under the
cancer waiting times rules. Start with `obt_cwt_pathway` for the
individual pathway record, identified by `record_id`.

In `fct_cwt_pathway__performance` a row describes a provider's share of
a performance measure. For the 62-day measure, the investigating trust
and the treating trust can share responsibility for one pathway.
`fct_cwt_pathway__breakdown_62_day` explains that split. Counting rows
in the performance table as patients would count some people twice.
