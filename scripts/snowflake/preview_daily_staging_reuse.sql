-- One row per staging table built by the daily job in the last 28 complete UTC days.
-- Compare today's source metadata with the start of the preceding model build.
-- This measures past compute worth investigating. It cannot detect changes to
-- model code, view logic or date-dependent outputs. Do not use it to skip builds.
with recursive
models as (
    select unique_id, name, schema_name, materialization, depends_on_nodes
    from data_lake__ncl.dbt_observability.dbt_models
    where package_name = 'wnl_analytics' and database_name = 'STAGING'
),

-- Follow the deployed graph through staging and raw models to each source.
-- An unresolved parent (including a seed or another layer) blocks reuse.
edges as (
    select m.unique_id, d.value::varchar as parent_id
    from models m,
        lateral flatten(input => parse_json(m.depends_on_nodes), outer => true) d
),

lineage (model_id, parent_id) as (
    select m.unique_id, e.parent_id
    from models m
    join edges e on m.unique_id = e.unique_id
    where m.materialization = 'table'
    union all
    select l.model_id, e.parent_id
    from lineage l
    join edges e on l.parent_id = e.unique_id
),

leaves as (
    select distinct l.model_id, l.parent_id
    from lineage l
    left join models m on l.parent_id = m.unique_id
    where m.unique_id is null
),

-- The hourly snapshot records the underlying objects, not the DATA_LAKE
-- views recreated at 03:00. Reject ambiguous, missing or stale mappings.
sources as (
    select data_lake_object_fqn, table_type, last_altered, snapshot_timestamp_utc
    from data_lake.meta.source_freshness
    qualify count(*) over (partition by data_lake_object_fqn) = 1
),

inputs as (
    select
        l.model_id,
        count(*) as inputs,
        count(f.last_altered) as mapped_tables,
        max(convert_timezone('UTC', f.last_altered)::timestamp_ntz) as last_input_change_utc,
        min(f.snapshot_timestamp_utc) as snapshot_utc
    from leaves l
    left join data_lake__ncl.dbt_observability.dbt_sources s on l.parent_id = s.unique_id
    left join sources f on s.relation_name = f.data_lake_object_fqn
        and f.table_type = 'BASE TABLE'
    group by l.model_id
),

-- Include weekly, full and deploy runs when finding the previous result.
history as (
    select
        r.unique_id,
        r.query_id,
        r.status,
        i.selected,
        i.yaml_selector,
        i.full_refresh,
        i.run_started_at::timestamp_ntz as started_utc,
        lag(iff(r.status = 'success', i.run_started_at::timestamp_ntz, null))
            over (partition by r.unique_id order by i.run_started_at::timestamp_ntz) as previous_success_utc
    from data_lake__ncl.dbt_observability.dbt_run_results r
    join data_lake__ncl.dbt_observability.dbt_invocations i using (invocation_id)
    join inputs x on x.model_id = r.unique_id
    where i.command = 'build' and i.target_name = 'prod'
        and i.run_started_at::timestamp_ntz >= dateadd(day, -35, sysdate()::date)
),

daily as (
    select
        h.unique_id,
        a.credits_attributed_compute as credits,
        coalesce(
            x.inputs = x.mapped_tables
            and x.snapshot_utc between dateadd(hour, -2, sysdate()) and sysdate()
            and x.snapshot_utc >= h.started_utc
            and x.last_input_change_utc < h.previous_success_utc,
            false
        ) as inputs_unchanged
    from history h
    join inputs x on x.model_id = h.unique_id
    left join snowflake.account_usage.query_attribution_history a
        on h.query_id = a.query_id
        and a.start_time >= dateadd(day, -29, sysdate()::date)
    where h.started_utc >= dateadd(day, -28, sysdate()::date)
        and h.started_utc < sysdate()::date
        and (h.selected like '+tag:daily source:olids+ %' or h.yaml_selector = 'daily_reuse')
        and not h.full_refresh and h.status = 'success'
)

select
    m.schema_name,
    m.name as model_name,
    x.inputs,
    x.mapped_tables,
    x.snapshot_utc,
    x.last_input_change_utc,
    count(*) as daily_builds,
    count(d.credits) as builds_with_credits,
    sum(d.inputs_unchanged::int) as builds_with_unchanged_inputs,
    round(sum(d.credits), 5) as model_credits,
    round(sum(iff(d.inputs_unchanged, d.credits, 0)), 5) as credits_with_unchanged_inputs
from daily d
join models m on m.unique_id = d.unique_id
join inputs x on x.model_id = d.unique_id
group by all
order by credits_with_unchanged_inputs desc nulls last, model_name
