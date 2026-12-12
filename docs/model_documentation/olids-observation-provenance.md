# Expanded OLIDS observations

The upstream observation table combines recorded codes from observations,
allergies and referral requests. Analysts keep using the existing ID, code,
label and date fields. Source-table placement is provenance, not a separate
clinical eligibility rule. Existing code-list and date rules remain unchanged.

## Fields available to consumers

`stg_olids_observation.id` is populated and unique across the combined feed.
Native observation IDs remain unchanged. Added records have deterministic UUIDs,
so the same source record receives the same observation ID on every rebuild.
The upstream profile found one original ID shared by different source entities;
using the original IDs unchanged would not preserve observation ID uniqueness.

Raw and staging expose these upstream fields:

- `source_entity`: original delivery table.
- `source_record_id`: original UUID within that table.
- `allergy_medication_name`: medication name recorded on an allergy record.

The source fields are available for explicit use in staging. They are not added
to the shared macro outputs. `get_observations` keeps its existing `id` field;
`get_ltc_lcs_observations` and `get_ltc_lcs_observations_latest` keep
`observation_id`. Each macro adds only `allergy_medication_name`, which is clinical
content rather than tracking metadata. A consumer needing source provenance can
join its observation ID back to staging.

Staging excludes deleted records, records without a person ID and rows marked
as GP2GP copies (`is_gp2_gp_copy`). It does not exclude every GP2GP import.
Measurement fields and problem flags remain null where the added source has no
applicable value. The change to expose the source fields did not change
programme models or published outputs, including C-LTCS and Valproate.

## Validation and publication

[dbt-OLIDS PR 298](https://github.com/wnl-icb-analytics/dbt-OLIDS/pull/298)
introduced the combined population. The upstream publication supplied the
new columns before staging exposed them. Models reading only the original
columns also receive the extra rows.

The raw model is regenerated with the established source generator. Source YAML
and staging explicitly project the new fields. Validate in the existing `dev`
target and shared `DEV__` layers after upstream publication. The upstream
[full profile](https://github.com/wnl-icb-analytics/dbt-OLIDS/blob/main/docs/expanded-observation-completeness.md)
contains row preservation, completeness and code-list checks.

## Avoiding duplicate referral counts

[Valproate issue 1126](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1126)
described a referral appearing both as a request and as an expanded observation.
The extra copy affected event counts and IDs, but left presence flags and
earliest and latest dates unchanged. `int_valproate_araf_referral_events` now
keeps the request and skips the observation linked by `observation_id`.
The separate foot-screening question is recorded in
[issue 1125](https://github.com/wnl-icb-analytics/dbt-analytics/issues/1125).
