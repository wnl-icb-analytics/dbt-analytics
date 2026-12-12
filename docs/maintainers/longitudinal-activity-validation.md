# Longitudinal activity validation

The first checks used the shared `dev` target on 11 September 2026.
Later sections record further checks and the original deployment plan. Only
non-identifying aggregates were returned. OLIDS incremental loading is in
dbt-OLIDS #302. Encounter context is prepared separately in dbt-OLIDS #303. The
initial person-lookup correction below rewrote the prepared OLIDS snapshots; the
later context validation also rebuilt the clinical snapshot from conformed data.

The initial September checks predate the PR review corrections. The shared views no
longer sort their complete unions; timeline consumers must supply `ORDER BY`.
APC clinical items with conflicting spell and episode person keys now retain a
null cross-system patient key. The historical results below predate these fixes.
The SUS adapter needs a full refresh to correct stored attributions, followed by
downstream validation as described in [the deployment guidance](../model_documentation/longitudinal-activity.md).

## Grain, time and increment behaviour

All source adapter grain tests pass. Both shared outputs pass their global ID
uniqueness and time-consistency tests. The shared clinical uniqueness check took
5 minutes 2 seconds on M across about 2.33 billion rows in the final build. That
build passed seven models and ten tests, including the OLIDS passthrough grains
and both shared time checks. The final SUS refresh also passed its grain test.

An eight-model repeat incremental build and ten tests passed in 3 minutes
14 seconds. Counts and whole-row aggregate fingerprints matched before and
after the run for every materialised adapter. Separate full-source queries,
compiled with `--full-refresh`, produced identical counts and fingerprints.
Those comparisons exercise the complete output, not just its selected key.

The synthetic Snowflake lifecycle check uses the repository delivery and
withdrawal macros. It passed new historical activity, per-type watermarks,
equal delivery timestamps, null receipts, changed milestone dates, removed
optional milestones, withdrawn records, repeat-run idempotence and monthly
reconciliation of a delivery behind the watermark.

Run the checks with:

```powershell
uv run scripts/checks/test_navigation_warehouse.py
uv run scripts/checks/navigation_incremental_fixture.py > logs/navigation-fixture.sql
snow sql -c dbt-admin --warehouse WH_NCL_ENGINEERING_XS -f logs/navigation-fixture.sql
```

The SQL fixture creates only session-temporary tables in the existing DEV
schema. Five warehouse-selection checks also pass. Actual Snowflake query
history confirms that initial MHSDS and CSDS adapter builds used L. Table
metadata confirms person-first clustering with the timestamp/date expression.

The revised coverage table aggregates prepared adapters directly. Its query plan
contains no sort operators, compared with two when it read the ordered analyst
views. A DEV build on M fell from 8 minutes 40 seconds to 15 seconds. A later
concurrent validation run took 52 seconds; its grain test passed. Existing
source references supply the clinical labels; no terminology service runs at
query time. New model descriptions and owner checks pass.

The shared reporting models were moved to `DEV__REPORTING.CROSS_SYSTEM` with
Snowflake renames. The event view now includes a final person/date/time/ID sort
for direct lookups. A synthetic filtered lookup without an outer `ORDER BY`
interleaved source rows by date and time, excluded the other synthetic person,
put undated rows last. The final date-anchor convention places date-only
midnight anchors before timed rows on the same day, without claiming within-day
sequence. The compiled model passed. Applying the view definition preserved its
existing metadata and grants and did not rebuild any data tables. Outer queries
still need their own `ORDER BY` when result ordering must be guaranteed.

## Milestone additions, 1 October 2026

The MHSDS, CSDS and SUS adapters were fully refreshed in the shared `dev`
target after adding the milestones below. Figures are rounded aggregates.

| Source record type | Source rows | Milestones | Dated | Clock time | Parent |
|---|---:|---|---:|---:|---:|
| MHSDS legal-status period | ~155K | start, end (~87%) | 100% | 99-100% | none recorded |
| MHSDS community treatment order | ~18K | start, end (~73%) | 100% | date only | 100% |
| MHSDS order recall | ~3K | start, end (~84%) | 100% | 100% | 100% |
| MHSDS leave of absence | ~330K | start, end (~99%) | 100% | ~100% | ~100% |
| MHSDS home leave | ~26K | start, end (~96%) | 100% | ~97% | ~100% |
| MHSDS absence without leave | ~5K | start, end (~92%) | 100% | ~97% | ~100% |
| MHSDS restrictive intervention | ~54K | start, end (~97%) | 100% | ~91-93% | ~100% |
| MHSDS discharge readiness | ~6K | start, end (~88%) | 100% | date only | ~100% |
| MHSDS onward referral | ~61K | onward referral | 100% | ~64% | ~100% |
| CSDS onward referral | ~316K | onward referral | 100% | date only | 100% |
| ECDS referred-to service | ~2.8M | onward referral; assessment (~39%) | 100% | ~99-100% | 100% |
| ECDS attendance | ~3.4M with a value | clinically ready to proceed | 100% | 100% | attendance branch |

Every start or primary milestone count equals its source fact row count. Every
end or assessment count equals the source rows with that date. No primary
milestone was undated, so the undated-retention rule removed nothing.
Person-conflicting parents are not promoted: under 0.3% of leave,
restrictive-intervention and MHSDS onward-referral rows, and under 0.02% of
orders, recalls and readiness periods. No CSDS onward referral conflicts with its referral.
ECDS referrals take their person key from the attendance and cannot conflict.

About 59% of discharge-readiness periods name a hospital spell absent from
`fct_mhsds_hospital_provider_spell_mhs501`, and their referral is also absent from
`fct_mhsds_referral_mhs101`. Following the established rule for an absent parent, the
recorded spell ID is still promoted. MHSDS onward referrals keep the same
convention for the ~0.2% whose referral is absent.

Labels cover every populated code except two sets. About 5% of discharge-delay
reasons are unmatched, and about half of MHSDS onward-referral reasons are
pre-2021 codes outside the current UKHFD list; they keep the code with a null
label. Receiving organisations are present on ~88% of MHSDS and ~67% of CSDS
onward referrals; all but ~0.1% of those codes have a reference name.

### Per-list lookup validation, 15 October 2026

The legal-status start reason, end reason and mental category now use separate
`nhs_dd_` lookups. MHSDS and CSDS onward referrals share
`nhs_dd_onward_referral_reason`. Read-only comparisons against the pre-merge
bundles found identical latest and historical definitions, with no missing or
extra rows across the retained fields. The new staging, history and latest
models have no duplicate grain keys or null codes.

The three changed facts also matched their pre-merge SQL on row counts,
distinct keys and whole-row aggregate fingerprints. These comparisons used
inlined source SQL for the lookups, so they did not depend on stale DEV lookup
tables. Parse and compilation passed for the changed models and their
downstream consumers, including the MHSDS and CSDS adapters. Snowflake EXPLAIN
passed for every selected SQL model; the semantic model compiled separately.
No adapter or shared reporting model was rebuilt.

### Milestone timing checks

ECDS clinically-ready timestamps carry `+01:00` or `Z` offsets matching UK local
time. Their local clock agrees with the supplied minutes since arrival for ~97%
of attendances. The ECDS referral request date and time are complete; the
request falls after recorded departure for ~6%, so the request time is not
substituted by the departure time.

The adapter grain tests, the shared event ID uniqueness test and the shared
time-consistency test pass. A repeat incremental run left counts and whole-row
aggregate fingerprints of all three adapters unchanged. The new onward referral
facts pass their grain tests. CSDS uses the ETOS v1.6.10 CYP105 successor key
(referral, onward referral date and reason). MHSDS uses the same fields plus
provider and supplied time; ~0.1% of its keys had more than one accepted
version and keep the latest.

### Required milestone deployment

These instructions record the original rollout. They apply only to the
split deployment described below.

The agreed fold combines PR #1209, PR #1284 and PR #1283 into PR #1165 before
one production deployment. That deployment builds the adapters from scratch,
so the separate full refreshes below are needed only if PR #1165 deploys without
PR #1283.

In that case, the development full refresh above does not migrate production.
PR #1283 adds columns to `int_mhsds_healthcare_event`,
`int_csds_healthcare_event` and `int_sus_healthcare_event`. Their
`on_schema_change='fail'` setting rejects an ordinary incremental build against
the previous schemas. All three need a full refresh before their consumers
rebuild. The MHSDS refresh adds `outcome_code` and `outcome_name` and populates
historical legal-status start and end reasons. The SUS refresh populates
historical APC admission and discharge method codes and labels. Allowing new
columns alone would leave historical ECDS attendances without clinically-ready
milestones when their delivery timestamps fall behind the stored watermark.

For this separate rollout, the maintainer must:

1. Add `[skip deploy]` to the pull-request title before merging to `main`, using
   the existing [deployment control](github-actions.md#production-deployment).
   Pause scheduled production builds and prevent other deployments until this
   rollout finishes; the marker only skips this merge's automatic deployment.
   Wait for active production builds to finish.
2. Check out the merged revision in the deployment environment with the tracked
   `profiles.yml` and established production credentials. The base longitudinal
   adapters and their other source branches must already be deployed.
3. Run the commands below from the repository root in Bash. They stop on the
   first failure. Inspect the listed selection before running the builds.
   Use `rollout_target=dev` when rehearsing in the existing shared DEV layers.

```bash
set -euo pipefail
rollout_target=prod
event_adapters=(int_mhsds_healthcare_event int_csds_healthcare_event int_sus_healthcare_event)
event_parents=(+int_mhsds_healthcare_event +int_csds_healthcare_event +int_sus_healthcare_event)
event_consumers=(int_mhsds_healthcare_event+ int_csds_healthcare_event+ int_sus_healthcare_event+)

dbt deps
dbt ls --target "$rollout_target" --profiles-dir . --select "${event_parents[@]}" "${event_consumers[@]}"

# Build new and changed dependencies before refreshing the adapters.
dbt build --target "$rollout_target" --profiles-dir . --select "${event_parents[@]}" --exclude "${event_consumers[@]}"

# Refresh all history, with --full-refresh confined to these three adapters.
dbt build --target "$rollout_target" --profiles-dir . --full-refresh --select "${event_adapters[@]}"

# Exercise the next increment and rebuild and test all downstream consumers.
dbt build --target "$rollout_target" --profiles-dir . --select "${event_consumers[@]}"
```

The consumer selection includes `fct_person_healthcare_event` and
`dq_person_activity_coverage`. Require successful adapter grain tests and shared
event uniqueness and time-consistency tests before treating the outputs as
current. The existing `DBT_ADMIN` hook uses `WH_WNL_OLIDS_L` for the adapter full
refreshes and restores the profile warehouse afterwards.

After these commands pass, manually dispatch `dbt-deploy.yml` on the merged
revision to complete the ordinary production build and publish deployment
state. A manual dispatch alone does not full-refresh these adapters. Resume
scheduled builds and other deployments only after it succeeds. If any step
fails, keep builds paused and resolve the failure before rerunning that step
and the remaining steps; dbt does not roll back models already built. Record
the revision and build results without patient-level output.

## Person lookup correction

An analyst XS clinical lookup took 49 seconds and scanned about 123 GB.
OLIDS stored a numeric `sk_patient_id` but clustered by its different
`person_id`. The staging text conversion and trimming prevented useful pruning.

Both prepared OLIDS snapshots were rewritten on L, preserving grants, column
metadata and all source values. `sk_patient_id` is now stored as text and leads
the clustering key. Staging retains the missing-key sentinel rule without
trimming the already canonical key. Counts and whole-row aggregate fingerprints
matched after converting the old numeric key to text for comparison: about 179
million events and 1.97 billion clinical records. Rewriting the prepared
snapshots took 31 seconds for events and 489 seconds for clinical records; these
timings exclude the separate fingerprint checks.

Re-planning the same lookup inside Snowflake, returning only scan statistics,
reduced the OLIDS branch from 6,569 assigned partitions to one, about 19 MB.
The complete query plan fell from 123.1 GB to 126.4 MB across 25 partitions.
These are planned scan sizes, not a measured post-change execution time.

Both shared views retain the upstream OLIDS UUIDs without text prefixes,
including event-to-clinical links. The clinical view now applies the same
person/date/time/ID presentation order as the event view. Its synthetic direct
lookup passed dated, timed, date-only, undated and other-person cases. Both
projects compiled and the five changed analytics views built successfully.
The corresponding source changes must merge before the next scheduled OLIDS
build to retain the corrected storage layout.

## Population reconciliation

These are source records, not distinct clinical occurrences or people. Counts
are rounded to millions.

| Source | Event rows | Clinical rows |
|---|---:|---:|
| OLIDS | 179.3M | 1,974.9M |
| MHSDS | 28.0M | 26.3M |
| CSDS | 87.1M | 37.6M |
| SUS APC | 24.8M | 138.4M |
| SUS OP | 112.5M | 57.8M |
| ECDS | 71.2M | 96.1M |
| e-RS | 81.1M | Not a clinical-record source |

The final counts total about 584 million events and 2.33 billion clinical
records. ECDS grew by about 42,000 source clinical rows during validation; its
grain test passes.

The acute profiles found fewer than ten replayed APC procedure rows with
identical source position, code and date. Staging now removes those exact
replays and enforces its existing grain without the former error threshold.
Conflicting codes or dates at one position remain visible and fail the grain
test.

SUS procedure dates were present upstream but omitted from staging. They are now
exposed and retained in clinical records. Acute diagnoses without supplied dates
remain undated. The event adapter uses the general outpatient appointment model
so DNA and other non-attended slots are not lost through an attendance-only
encounter population.

## Known coverage limits

### MHSDS spell coverage and legal-status clocks, 11 October 2026

About 59% of retained discharge-readiness periods name a hospital spell absent
from the loaded MHS501 extract. Spell coverage is complete for some providers
and below 10% for others. Checks of raw spell history, accepted submissions and
alternative recorded keys found no recoverable link for the missing spells.
The recorded parent ID is retained unless a linked spell names a different
person. Changing keys cannot recover spells absent from this extract. The feed
owner needs to establish whether submission, loading or extraction scope causes
the gap.

Legal-status start times are supplied as recorded. About 3% of retained periods
start at midnight, with strong provider variation. The retained clocks match
the raw MHS401 clocks; staging and the milestones do not create midnight from
missing values. The MHSDS v6 specification requires a start time and gives no
midnight-as-unknown rule, so midnight is not treated as unknown. Provider
confirmation is needed to distinguish an actual midnight from a local default.

### SNOMED mapping validation, 11 September 2026

The new `snomed_concept` reference contains about 1.15 million recognised
concepts, including about 313,000 inactive concepts. Every concept has a
retained preferred term. Historical source concepts keep their original code,
without replacement by an active successor.

The initial mapping-validation snapshot, before the later ECDS delivery, was
(rounded):

| Adapter | Rows | Populated mapped codes | Historical source SNOMED records |
|---|---:|---:|---:|
| CSDS | 37.6M | 15.4M | 0.33M |
| MHSDS | 26.3M | 23.9M | 0.89M |
| ECDS | 96.0M | 93.4M | 1.32M |

The full refreshes passed all six grain and mapping tests. Aggregate
fingerprints prove identical row counts and values for every unchanged field.
Only mapped code, mapped label and mapped system changed, together with ECDS
source labels. No recognised source SNOMED code was replaced or left unmapped;
all mapped targets were recognised and had the latest retained label at build
time. `analyses/navigation/clinical_mapping_coverage.sql` reproduces those
aggregate checks without sorting the shared clinical timeline.

This adds direct mappings for about 129 million previously unmapped source
SNOMED records and fewer than 20 MHSDS Read records. It withholds about 39,000
existing CSDS and 23,000 MHSDS target codes absent from both available SNOMED
dictionaries and the history table. Their source rows, source codes and detailed
facts remain.

OLIDS retains its prepared EMIS mappings. Of its 1.97 billion clinical rows,
about 1.6 million have targets unrecognised in those references and about 3,000
have no map.
The available EMIS reference supplied no supported replacement for these
exceptions. Unrecognised does not establish invalidity. A further 23 million
OLIDS rows have recognised inactive targets, which remain valid historical
identifiers.

TRUD ingestion remains in `DATA_LAKE.TERMINOLOGY`. dbt maps the landing
resources through `scripts/sources`; only selected analytical references
belong in `REFERENCE.TERMINOLOGY`. No classification reverse map was used to
assign a clinical SNOMED code.

### Source coverage

`dq_person_activity_coverage` publishes missing patient keys, missing provider
codes, code-label coverage and date completeness by output and source type.
These are diagnostic counts, not automatic exclusion rules.

All populated OLIDS clinical codes have labels. ECDS has about 150 clinical
records with a code but no label. SUS APC and OP have about 180,000 and 142,000
respectively.
The adapters retain them and their original source position.

The separate source-reference change in #1174 reduced unlabelled CSDS codes
from about 6.77 million to 5.59 million, recovering about 1.18 million supported
labels. Historical
CTV3 term identifiers can supply labels without an inferred SNOMED mapping.
Source counts and aggregate fingerprints of IDs, codes, dates, values and person
keys remained unchanged. Residual Read/CTV3 interpretation is tracked in #1175.
See [CSDS clinical validation](csds-clinical-validation.md).

MHSDS has about 169,000 populated clinical codes without labels. The small
increase is limited to source placeholders that previously matched the legacy
empty Dictionary key labelled "Unknown". No non-empty legacy ICD-10 definition
was lost.

MHSDS retains about 8.8 million clinical records whose stored timestamp has
unknown submitted clock precision. Their available day now has date precision
and a midnight sorting anchor. The source fact retains both stored and
separately supplied dates; about 2,500 source inconsistencies remain explicitly
flagged. Another 11,000 or so MHSDS clinical records have no supported date.
Date-only records with validated dates remain on those days.

Both shared outputs pass the time-consistency checks: every retained date has
the documented timestamp anchor, genuine clock times are preserved, and missing
clinical dates remain null. The final coverage contains about 22,000 undated
events and 142 million undated clinical records. Parent and recording dates do
not replace a missing clinical date.

The clinical output now retains interpreted assessment scores, non-score status
and tool labels. All of the roughly 251,000 numeric MHSDS non-score responses
remain excluded from `assessment_score_numeric`. Coding positions, the ECDS
primary-diagnosis indicator and SUS present-on-admission information retain
their source meanings.

OLIDS #303 supplies separate dated encounter context for about 50,000 otherwise
undated observations. Its full refresh passed the three grain/type tests and
synthetic checks for missing, deleted and different-person encounters.
Whole-population ID/date/recording-date fingerprints match the conformed
candidate. The stable key remains text, clustered by `sk_patient_id,
clinical_record_date`.

The final shared adapters identify about 1.36 million conflicting OLIDS
encounter links and about 1,200 conflicting APC episode links. None supplies a
promoted parent ID or parent context date. Source keys remain in the detailed
models. Outpatient person agreement is not labelled independently verified when
its person key comes from the same appointment relation.

Provider gaps include actions with no service context and OLIDS local
organisation coverage. Missing provider codes are not filled from a person's
current practice. Population and delivery windows differ across sources; see
the [analyst guide](../model_documentation/longitudinal-activity.md).

## e-RS anomalous slot investigation

There are about 130 slots more than two years beyond the profile date. This is a
diagnostic threshold, not a specification booking limit. About 90 have
years of 2100 or later. All were already over two years ahead at their
first observed action.

The investigation checked the full action histories, explicit rebooking links,
other slots for the same referral/service, raw extract versions and recorded
SUS booking-reference links. No raw version provides a different timestamp for
the same action. The single explicit rebooking link does not resolve to a
near-term slot. About ten suspect slots have another near-term slot on the
same referral/service; a few match month, day and clock time and appear later.

About 15 suspect slots have a SUS outpatient booking-reference match with the
same patient key. About ten have a unique matching month/day. Fewer than ten
also match the exact clock time and provider. All those candidate dates follow
the first e-RS action. None duplicates an existing e-RS slot or competes with
another suspect slot for the same candidate. Most original years are 2100 or
later.

Those candidates are corroborated recovery candidates. Applying them would
establish a cross-source date-recovery rule; the original dates remain unchanged
pending the business owner's decision. The remaining records have no
demonstrated repair. No dates are corrected by rearranging their digits. The
outstanding source date-quality and recovery decisions are tracked in #1176.

`analyses/navigation/ers_appointment_date_recovery_profile.sql` reproduces the
strong-candidate aggregate checks without returning person-level records.
These counts do not establish a general maximum future booking date.
