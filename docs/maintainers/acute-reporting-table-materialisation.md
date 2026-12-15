# Acute reporting table materialisation

## Decision record

- **Date:** 12 October 2026
- **Requested by:** Ibrahim Somaiya (Ibby)
- **Area:** `REPORTING.ACUTE`
- **Decision:** Materialise every acute reporting model as a table and rebuild the models daily.

## Request and rationale

Ibby asked whether the acute reporting outputs should all be tables because they contain joins, or are expected to gain joins and derived logic as the reporting layer develops. The team agreed to standardise the folder rather than retain a mixture of tables and views.

Materialising the models as tables means joins and calculations run once during the dbt build instead of being repeated for every analyst query. This provides consistent object behaviour in `REPORTING.ACUTE` and more predictable query performance for users.

## Change made

The following models were already tables and remain unchanged:

- `fct_person_sus_apc_recent`
- `fct_person_sus_uec_recent`
- `obt_encounter_uec`

The following models are changed from views to tables:

- `fct_person_sus_op_recent`
- `obt_appointment_op`
- `obt_encounter_apc`
- `obt_encounter_op`

The `models/reporting/acute` folder is tagged `daily` in `dbt_project.yml`.
The [scheduled builds](../../.github/workflows/dbt-scheduled.yml) use `+tag:daily`
to select the acute models and their upstream dependencies. Snowflake dispatches
the build at 06:00 London time. The weekly build runs on Mondays. On the first
of each month the monthly full refresh replaces the daily or weekly build.

## Operational effect

- Analysts query persisted tables instead of executing the underlying joins on every query.
- Data reflects the most recent successful scheduled build rather than changes in upstream data appearing immediately through a view.
- Check each table's refresh time if the job fails. A test can fail after dbt has replaced a table, and other tables may still hold an earlier version.
- The change does not alter model SQL, column names, or business logic.

## Review focus

Reviewers should confirm that a daily refresh is sufficiently frequent for acute reporting and that downstream consumers do not rely on immediate pass-through changes from the former views.
