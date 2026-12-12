-- Direct reads of deployed staging and modelling views per production build.
-- Include dbt's extra statements for incremental models and hooks. Exclude
-- view DDL and queries that read no bytes. Query costs overlap between views
-- and include downstream work. They are not estimates of savings.
with views as (
    select name, lower(alias) as relation_alias, lower(schema_name) as schema_name,
        lower(database_name) as database_name
    from data_lake__ncl.dbt_observability.dbt_models
    where package_name = 'wnl_analytics' and materialization = 'view'
        and database_name in ('STAGING', 'MODELLING')
),

queries as (
    select query_id, start_time, execution_time / 1000 as seconds,
        bytes_scanned / 1e9 as gb,
        regexp_substr(lower(query_text), '(test|model)\\.wnl_analytics\\.([a-z_0-9]+)', 1, 1, 'e', 2) as node,
        regexp_substr_all(lower(replace(query_text, '"', '')),
            '(from|join)\\s+((staging|modelling)\\.\\w+\\.\\w+)', 1, 1, 'e', 2) as relations
    from snowflake.account_usage.query_history
    where start_time >= dateadd(day, -28, sysdate()::date) and start_time < sysdate()::date
        and query_tag = 'dbt_analytics_prod' and bytes_scanned > 0
        and query_type in ('SELECT', 'CREATE_TABLE_AS_SELECT', 'INSERT', 'MERGE', 'DELETE', 'UPDATE')
),

-- Count repeated references within a statement once. SQL text can miss
-- indirect reads or include branches that the optimiser later removes.
direct_reads as (
    select distinct q.query_id, q.node, q.start_time, q.seconds, q.gb, f.value::varchar as relation
    from queries q, lateral flatten(input => q.relations) f
),

runs as (
    select r.invocation_id, split_part(r.unique_id, '.', 3) as node, r.resource_type,
        i.run_started_at::timestamp_ntz as started_utc, i.run_completed_at::timestamp_ntz as ended_utc,
        (i.selected like '+tag:daily source:olids+ %' or i.yaml_selector = 'daily_reuse') as is_daily
    from data_lake__ncl.dbt_observability.dbt_run_results r
    join data_lake__ncl.dbt_observability.dbt_invocations i using (invocation_id)
    where i.command = 'build' and i.target_name = 'prod'
        and i.run_started_at::timestamp_ntz >= dateadd(day, -28, sysdate()::date)
        and i.run_started_at::timestamp_ntz < sysdate()::date
),

-- Omit statements with ambiguous invocation matches.
linked as (
    select v.name, d.query_id, d.node, d.seconds, d.gb, r.invocation_id, r.resource_type, r.is_daily
    from direct_reads d
    join views v on d.relation = v.database_name || '.' || v.schema_name || '.' || v.relation_alias
    join runs r on d.node = r.node
        and convert_timezone('UTC', d.start_time)::timestamp_ntz between r.started_utc and r.ended_utc
    qualify count(*) over (partition by v.name, d.query_id) = 1
),

per_build as (
    select l.name, l.invocation_id, l.is_daily, count(distinct l.query_id) as statements,
        count(distinct iff(l.resource_type = 'model', l.node, null)) as models,
        count(distinct iff(l.resource_type = 'test', l.node, null)) as tests,
        sum(l.seconds) as seconds, sum(l.gb) as gb, sum(a.credits_attributed_compute) as credits
    from linked l
    left join snowflake.account_usage.query_attribution_history a on a.query_id = l.query_id
        and a.start_time >= dateadd(day, -28, sysdate()::date) and a.start_time < sysdate()::date
    group by all
)

select name, count(*) as builds, count_if(statements >= 2) as reused,
    count_if(models >= 2) as multiple_models, count_if(is_daily and statements >= 2) as daily_reuse,
    median(statements) as median_statements, median(models) as median_models, median(tests) as median_tests,
    round(sum(seconds)) as consumer_seconds, round(sum(gb)) as consumer_gb,
    round(sum(credits), 4) as consumer_credits
from per_build
group by name
having count_if(statements >= 2) > 0
order by consumer_credits desc nulls last, name
