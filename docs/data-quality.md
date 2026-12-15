[Reporting schemas](README.md)

# Checking coverage and looking up codes

If a hospital's figures fall in the latest month, start by checking
whether the same providers have reported in both months. A table can
have new records even while one large provider's submission is missing.

## How recent are the records?

In `REPORTING.DATA_QUALITY`, `source_content_freshness` has one row for
each source it checks. `latest_content_date` is the latest valid date
found. `consensus_content_date` gives a date that better reflects the
usual coverage of the source. For hospital activity, this takes account
of how much each provider normally submits. `consensus_signal_detail`
explains how the date was chosen.

`dq_monitoring_current` gives the latest check on each monitored table.
Look at `status_reason` alongside the date of the check
(`measurement_date`). A warning can be about the age of the data
(`freshness_status`) or a change in the number of rows (`variance_status`).
`dq_monitoring_metrics_history` keeps the earlier checks for the same
`table_id`.

## Which provider is missing?

For [hospital activity](acute.md) and [SLAM contract data](slam-data-guide.md),
`dq_monitoring_provider_current` shows each monitored provider separately.
Check `status_reason` and the change in the number of records
(`row_count_change`). For SLAM, `submission_status_reason` also tells
you whether the latest month arrived on time. This field is blank for
hospital activity in SUS. These checks cover selected providers only.

Two services keep their submission checks with their activity tables.

- [Community services](community.md) use `REPORTING.COMMUNITY.dq_csds_provider_submission`.
- [Mental health services](mental-health.md) use `REPORTING.MENTAL_HEALTH.dq_mhsds_provider_submission`.

## Looking up a code in `REFERENCE`

The same code can mean different things in different lists. Check what
the field describes before looking up the label.

| Field in the report | Where to find the meaning |
|---|---|
| Treatment function on a waiting list | `DATA_DICTIONARY.nhs_dd_treatment_function` gives the latest definition of each specialty code. |
| Hospital provider | `ORGANISATION.organisation_nhs_provider` gives one record per `organisation_code`. A provider can run several sites. |
| SNOMED clinical code | `TERMINOLOGY.snomed_concept` gives the `preferred_term` for a `snomed_code` and shows whether it is still active. |

The [reference catalogue](model_documentation/reference-catalogue.md)
covers clinical measurements, assessment scales and mappings between
coding systems.
