# SLAM contract data in `STAGING.SLAM`

For the costs attributed to patients and comparisons between areas, see
[costs and the resource index](costs.md).

This guide follows the four SLAM contract feeds (ACM, PLCM, DrPLCM and DePLCM)
through the checks that turn provider submissions into monthly figures.

For monthly totals, use `STAGING.SLAM.STG_LSACM_LATEST` (aggregate activity and
prices), `STG_LSPLCM_LATEST` (patient-level activity), `STG_LSDRPLCM_LATEST`
(drugs) or `STG_LSDEPLCM_LATEST` (devices). The tables without `_LATEST` keep
earlier submissions too. A provider can correct a previous month's figures.

## The pipeline

```
1. Provider file            spreadsheet/CSV, layout varies by provider/month/revision
        │
        ▼
2. WNL_ServicesDataLocal    values stored positionally as Col1..ColN;
   (ISL loader)             column meanings stored separately as a T-SQL string
        │                   per file in Log_ProcessingEvent.SourceColumnHeaders
        ▼
3. Layout resolution        every distinct layout fingerprinted (md5) into
   (DATA_LAKE.SDL pipeline) META_SCHEMA_VERSIONS; each file matched to its layout
        │                   (LSPLCM alone: 101 layouts across 18,583 files)
        ▼
4. <feed>_raw views         positions resolved to named columns -
        │                   one CASE branch per layout per column
        ▼
5. <feed>_mapped views      canonical column names (COALESCE across provider
        │                   spelling variants) + TRY_CAST data types
        ▼
6. DATA_LAKE.SDL.<FEED>     materialised tables, loaded nightly, with the META_*
        │                   tables tracking files, exceptions and row coverage
        ▼
7. STAGING.SLAM.STG_*       dbt staging: cleaned dv_ fields, sparse columns
        │                   dropped, all submission versions retained
        ▼
8. STG_*_LATEST views       current statement for each provider, file site and
                            activity month, including parallel contracts
```

Stages 1–6 are the platform pipeline (Snowflake-Deployment repo, `services_data_local`). Stages 7–8 are this dbt project.
The [scheduled workflow](../.github/workflows/dbt-scheduled.yml) also refreshes
SDL at 09:00 and 13:00 UK time. It can reuse unchanged tables within the day.

## 2–3. Positional storage and layout resolution

**Problem.** Provider files do not share a column layout — it varies by provider, by month, and by revision within a month. The ISL loader handles this by storing every file's values positionally (`Col1..ColN`) in `Master_<feed>_Data`; the table itself carries no column meanings at all. What each position meant is recorded per file in a different table, `Log_ProcessingEvent.SourceColumnHeaders`, as the literal T-SQL select fragment the loader used:

```
[Col1] AS [FinancialMonth], [Col2] AS [CCG], [Col3] AS [Provider Code], ...
```

That string is the only record of each file's schema. The data is unreadable without it: there is no header row, no metadata table, no convention — the schema of a 600M-row table exists as SQL text inside a log column. Reconstructing usable tables from this is a four-step recovery.

**Step 1 — parse the T-SQL.** Each `SourceColumnHeaders` string is parsed (`[Col(\d+)] AS [([^\]]+)]`) into (position → header) pairs. The headers are whatever the provider typed into row 1 of their spreadsheet, so the extracted names then go through identifier sanitisation. The sanitiser's special cases are an inventory of what actually arrived in provider headers: columns named just `%`, `#` or `&`; embedded `+`, `<`, `>`, `=`, `*`, `?`, `!`, `@`, `$` and `|`; `...` run-ons; brackets, colons, slashes and repeated whitespace; names that collide with SQL reserved words; names starting with a digit. Each gets a deterministic rewrite (`%` → `percent`, `<` → `_lt_`, camelCase split at acronym boundaries) so every header becomes a stable unquoted snake_case identifier.

**Step 2 — fingerprint layouts.** The full mapping string is md5-hashed; every distinct layout becomes one `version_id` in `META_SCHEMA_VERSIONS`. The same layout always produces the same id, however many files use it. LSPLCM has 101 distinct layouts across 18,583 files; the four SLAM feeds together have 236.

**Step 3 — match every file to a layout** in `META_FILE_VERSIONS`:

- Primary: the file's header string equals a known layout, byte for byte. The matching is fragile by nature — provider headers contain `£` and `&`, which deployment tooling mangles between codepages, so the layout strings are round-tripped base64-encoded to keep the comparison exact. One altered character and the file never matches.
- Fallbacks, for files whose log row has no headers at all (a common loader behaviour for re-sent files): same `HeaderID` as a matched sibling file, then same `ProfileCode` (same layout family). `MATCH_METHOD` records which path resolved each file. These cascade-matched files can be loaded long after newer ones, which is why file ids are not in load order.
- No match: the file is excluded and listed in `DATA_LAKE.SDL.META_UNMAPPED_FILES` with a reason.

**Step 4 — generate the resolution views** (next section). All four steps are code-generated from the metadata, not hand-maintained: when a provider invents a new layout, the pipeline re-derives everything.

**Coverage.** At the time of writing, 3 SLAM files (of ~50,000 loaded) are unmapped — all `data_not_logged`, where the log row exists but the data rows never arrived upstream. New files appear briefly as `not_yet_refreshed` until the nightly refresh. `DATA_LAKE.SDL.META_ROW_COUNT_COMPARE` shows source-vs-loaded row coverage per feed (>99.999%).

## 4–5. Position-to-name resolution and canonical mapping

The `<feed>_raw` views make the recovery executable. Each row joins to its file's `version_id`, and every output column is a CASE over versions stating where that column lives in each layout. From the LSPLCM view:

```sql
CASE
    WHEN fv."VERSION_ID" IN ('72a5f19843d37d2d') THEN d."Col49"
    WHEN fv."VERSION_ID" IN ('5dca51a88420d9a7') THEN d."Col32"
    WHEN fv."VERSION_ID" IN ('150ecfb64c560215') THEN d."Col46"
END AS activity_actual
```

The same column arrived in position 49, 32 or 46 depending on the layout. Rows from layouts that never contained the column are NULL. The full LSPLCM view is ~580 columns and 944 CASE expressions, generated from the metadata and regenerated whenever a new layout appears.

The `<feed>_mapped` views reconcile naming drift: where providers spelled the same concept differently across layouts (`ADHOC_ITEM_CODE` vs `ADHOCITEM_CODE`), a curated mapping declares the canonical name and the view COALESCEs the variants into it, applying TRY_CAST data types where declared.

### The control tables, and where to intervene

The whole resolution is driven by inspectable tables in `DATA_LAKE.SDL` — when a value looks wrong, these are the levers:

| Object | What it holds | When to look at it |
|---|---|---|
| `CONTROL_COLUMN_MAPPING` | Source alias → canonical name (+ optional data type). The deployed copy of the curated mapping CSV (`mappings/name_mapping.csv` in Snowflake-Deployment) | A column is misnamed, two variants aren't being COALESCEd, or a type cast is wrong — the fix is a CSV row, not SQL |
| `META_SCHEMA_VERSIONS` | Every distinct layout per feed, with its raw header mapping | Check what a specific layout said a position meant |
| `META_FILE_VERSIONS` | File → layout, with `MATCH_METHOD` (`headers` / `header_id` / `profile_code`) | A file's values look shifted — confirm it matched the right layout, and how |
| `META_FILE_REGISTRY` | Per-file metadata: original file name, row count, load timestamp | Trace a row back to the file it came from (`meta_file_id` + `meta_batch_id`) |
| `META_EXCEPTIONS` | Files whose headers matched no known layout | A provider invented a new layout — it sits here until mapped |
| `META_BUILD_STATE` | Per-feed incremental high-water mark + `NEEDS_REBUILD` flag | The final table lags the views, or a mapping change needs a rebuild |
| `META_NULL_RATE_PROFILE` | Null rate per (feed, column) | Judge whether a sparse column is worth requesting in staging |

The repair loop when something is wrong: diagnose with `META_FILE_VERSIONS`/`META_SCHEMA_VERSIONS` (did the file match the right layout?), fix the mapping in the CSV if it's a naming/typing problem, regenerate and redeploy the views (`generate.py` in Snowflake-Deployment), and let the nightly task rebuild the affected feed — `NEEDS_REBUILD` flips automatically when the view schema drifts from the table, or `SP_BULK_BACKFILL('<FEED>')` forces it immediately. New layouts follow the same loop: `audit.py <FEED>` lists the unmapped source columns, the CSV gains rows, and the pending files in `META_EXCEPTIONS` resolve on the next refresh.

Because every file carries `meta_file_id` and `meta_batch_id` all the way into STAGING, any individual staged row can be traced to its source file, layout and match method.

## 6. DATA_LAKE.SDL tables

Materialised nightly from the `_mapped` views. Minimal cleaning by design: canonical column names, positions resolved, very sparse columns removed. Values remain provider text — costs with `£` and commas, free-text dates and financial years pass through unchanged. DATA_LAKE preserves what arrived.

## 7. STAGING tables (dbt)

The four staging tables keep one row per `DATA_LAKE.SDL` source row. They use
the file registry for submission details and the organisation dictionary for
provider codes. The tables retain earlier submissions for comparison.

| Field | Method | Failure behaviour |
|---|---|---|
| `dv_financial_year` | Validated to `'YYYYYY'`; accepts `202526`, `2025/26`, `2025-26`, `2025-2026`; second year must follow the first | Only LSACM accepts a bare year between 2015 and 2030 as the start year (`2020` becomes `202021`). For invalid or missing years, try the file name (`PLCM_2627_InformationStandard...`), then the activity date on patient-level feeds. |
| `dv_financial_month` | Whole number 1 (April) – 12 (March) | Junk and fractional values → NULL, then derived from the activity date (PLD feeds) |
| `dv_financial_period_source` | Records `stated`, `file_name` or `activity_date` depending on the fallback used | Can still show a year source if the month is missing. Check both period fields. |
| `dv_total_cost` and all price/activity/quantity fields | Parsed to `NUMBER(38,6)` when the whole value is a number: pound signs and spaces removed, commas removed only in thousands groups, accounting-style `(1,234.56)` → negative, exponents (`4.97E-13`) accepted | Text (`TBC`, `100mg + 200mg`), Excel errors (`#DIV/0!`), decimal commas (`1,5`) → NULL; drug quantity text stays in `drug_quantity_raw` |
| `dv_dataset_created_at` | Provider's `DATE_AND_TIME_DATA_SET_CREATED` parsed across every format found in profiling (ISO, UK, US AM/PM, Excel serial numbers, several broken variants) | Unparseable values → NULL |
| `dv_provider_code` | Uses the row's provider code, or the file provider code if absent. Keeps codes listed as type 41 in the organisation dictionary | Otherwise takes the first three characters (`RAS00` → `RAS`). This does not verify the parent. |
| Activity/clinical dates | Parsed from ISO, UK `DD/MM/YYYY` and `DD-MM-YYYY`, `DD-Mon-YY(YY)`, two-digit-year `DD/MM/YY`, US `MM/DD/YYYY` only when it carries an AM/PM time (SQL Server exports), and Excel serial day numbers for 2000–2030 | Unparseable, time-only artefacts (`mm:ss.s`) → NULL |
| Column pruning | Columns <5% populated dropped (LSPLCM: 580 → ~60) | Originals remain in DATA_LAKE.SDL |

**Activity-date period derivation (PLD, Drugs, Devices).** If the year or month is still missing, the activity date fills only the missing part. PLD tries the activity end date, activity date and start date in that order, including the plain-named columns used by pre-Sep-2021 layouts. Drugs tries dispensing, delivery, activity end and activity dates. Devices tries the implementation date then the insertion date. The rule was validated before adoption: where both a stated period and an activity date exist, the months agree at 99.86% (PLD, 531m rows), 99.85% (Drugs) and 98.8% (Devices), with year-and-month jointly matching at 99.71% (Drugs); the drug delivery date agrees 100%. The derived periods were also checked against the independent load timestamp: 0.00% are logically impossible (activity after the file was loaded) vs 0.03% of provider-stated periods, with a tighter lag distribution — the derivation is measurably cleaner than the field it backfills around. Dates are gated to plausible values (April 2015 – today) so junk cannot create phantom periods. ACM is excluded — it is an aggregate feed with no activity dates. `dv_financial_period_source` makes every row's provenance visible.

The governing rule: invalid values become NULL, never guesses — and derivations are validated, gated and labelled. Originals are retained in a `*_raw` column alongside the `dv_` field, or in DATA_LAKE.SDL.

The `dv_` names are an established interface for this feed family. New model
families should prefer an unprefixed canonical business name, but enhancements
should not rename these fields merely to remove the prefix.

Staging does not validate code columns (POD, service, TFC pass through as submitted), join names onto codes, or apply reporting logic.

## 8. Latest-submission resolution (`_LATEST` views)

**Problem.** SLAM files are cumulative year-to-date restatements (typically 4–6 months per file), with no marker for which submission is current. Summing the staging tables directly double-counts roughly 8x. The provider-populated `DATE_AND_TIME_DATA_SET_CREATED` cannot order submissions reliably: ~10% of files contain more than one value in the field, and same-day resubmissions are ambiguous. `meta_file_id` is not monotonic with load time (~45% of consecutive loads have inverted ids, mainly cascade-matched back-dated files).

**How the views choose submissions**

The activity month comes from `dv_financial_year` and `dv_financial_month`,
including the fallbacks above. Arrival time never assigns an activity month.
A file covering April to September can supply six months. An October
submission correcting only June leaves the other five months in place.

1. For each feed, provider, file site and activity month, consider each
   recipient separately. Different recipients can hold parallel contracts.
2. Prefer files whose most common financial year matches the activity year.
   Within that group, use the latest ISL load time
   (`META_FILE_REGISTRY.CREATED_DATETIME`), then file and batch IDs to break ties.
   Keep files in the same group loaded in the preceding 12 hours too, as a
   submission can arrive in parts.
3. Check for changes of recipient. A later submission can replace one under
   an older recipient code if it covers at least 80% of the earlier submission's
   weight by commissioner and the month totals agree within 10% of the earlier
   non-zero total. ACM uses absolute actual prices for weight and signed actual
   prices for totals. The other feeds use row counts. The
   [selection model](../models/staging/commissioning/slam/stg_slam_latest_submission.sql)
   also lists reviewed changes of recipient.
4. If several files remain for the same provider, site and month, the
   [latest views](../macros/transformations/parse_slam.sql) keep the
   highest-ranked file's rows for each combination of commissioner, point of
   delivery and treatment function. This avoids counting overlapping data twice.

`STAGING.SLAM.STG_SLAM_LATEST_SUBMISSION` shows each selected file for the
provider, site and month. Use `files_in_slice` to spot multiple files and
`retired_recipient_codes` to investigate changes of recipient.

## Known limitations

1. **Incomplete periods.** Rows with a missing `dv_financial_year` or `dv_financial_month` can remain in the latest views. Check both fields before reporting monthly totals. Original values remain in `financial_year_raw` and `financial_month_raw`. (Before the activity-date fallback this was ~2% of PLD — 753 pre-Sep-2021 files whose layouts had no period columns at all — and ~0.4% of Drugs; the fallback recovers roughly two-thirds of the PLD gap.)
2. **74 cost values (of 51.6m populated, Drugs) do not parse** — true junk, NULL in `dv_total_cost`.
3. **Backloaded history ordering**: for ~340 provider-months (none in 26/27, concentrated 20/21–23/24), load order and the provider-stated creation date disagree about which file is latest. The views prefer a matching financial year before comparing load times.
4. **Upstream rebuilds rewrite history**: if the platform pipeline rebuilds a feed (schema drift), the staging tables are rebuilt from it and figures can change. Staging tests check row keys.
5. **Unmapped files**: anything in `META_UNMAPPED_FILES` is absent from all downstream layers. At the time of profiling there were 3 SLAM files, all missing their data upstream rather than awaiting mapping.
6. **Rows that do not follow their layout**: some provider rows carry an extra field (an unquoted `3,470.00`, an inserted value), so the rest of the row sits one column late and its last data field is lost. The platform pipeline finds these with `audit_rows.py`, repairs reviewed cases in `lib/row_repairs.py` and quarantines files that follow no single edit (`META_REJECTED_FILES`). Around 150 rows across all SDL feeds were affected by 2026-09; the audit is re-run to catch new ones.

### Provider coding issues

These are values a provider consistently sends in its own convention, not parsing or alignment faults. Staging passes them through as submitted; handle them in reporting where they matter.

| Provider | Feed | Issue | Scale |
|---|---|---|---|
| R1K00 | ACM, PLD, Drugs | Local code `598` as commissioner / residence responsibility | ~4M ACM, ~9M PLD rows |
| RKE00 | ACM, PLD | Site of treatment as `Q4` / `RKERKEQ4` rather than an ODS site code | ~7M ACM, ~6M PLD rows |
| RF400 | ACM | Site of treatment as a two-letter suffix | ~1.3M rows |
| DF904, DF900 | PLD | Age sent as a band (`18-64`), so age is NULL | ~1.2M rows |
| 8HH48 | PLD | Activity start dates sent as time-only Excel artefacts (`mm:ss.s`); unrecoverable, so the period falls back to the file name | ~3.5M rows |
| RHW00 | ACM | Dataset creation time sent as a time-only artefact in some 2024/25 files, so `dv_dataset_created_at` is NULL (latest-submission selection uses the load time, so it is unaffected) | ~14k rows |
| RP400 | Drugs | Drug quantity and unit of measure swapped; dose text stays in `drug_quantity_raw` and `dv_drug_quantity` is NULL | ~60k rows |
| RP600 | Drugs | One file with financial year as a five-digit number | ~55k rows |
| Several | ACM | Actual market forces factor holds price-sized values (tens of thousands) rather than a factor near 1 | ~25k rows |

## Verification queries

```sql
-- parse coverage: source cost values vs cleaned
select count(t.total_cost) as src, count(s.dv_total_cost) as cleaned
from DATA_LAKE.SDL.LSDRPLCM t
join STAGING.SLAM.STG_LSDRPLCM s on s.meta_sk_row_id = t.meta_sk_row_id;

-- number of selected files for a period
select count(*) as selected_file_months from STAGING.SLAM.STG_SLAM_LATEST_SUBMISSION
where feed = 'LSACM' and dv_financial_year = '202526' and dv_financial_month = 12;

-- rows excluded from month-level reporting (unrecoverable periods)
select count(*) as incomplete_period_rows from STAGING.SLAM.STG_LSDRPLCM_LATEST
where dv_financial_year is null or dv_financial_month is null;

-- restatement collapse: history vs latest
select (select count(*) from STAGING.SLAM.STG_LSDRPLCM) as history_rows,
       (select count(*) from STAGING.SLAM.STG_LSDRPLCM_LATEST) as latest_rows;
```

Column descriptions in Snowsight state what each derived field was parsed from and how failures behave. The cleaning code is in `macros/transformations/parse_slam.sql` and `models/staging/commissioning/slam/`.
