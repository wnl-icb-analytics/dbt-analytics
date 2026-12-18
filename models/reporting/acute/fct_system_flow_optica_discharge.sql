{{ config(enabled=target.name in ['dev', 'snowflake-dev'] and var('enable_optica_snapshot', false)) }}

with discharges as (
    select
        *,
        dateadd(day, 7 - dayofweekiso(discharge_date), discharge_date)
            as discharge_weekend_date
    from {{ ref('stg_optica_discharge') }}
    where duplicate_group_size = 1
        and (
            admission_date >= date '2023-10-01'
            or criteria_date >= date '2023-10-01'
            or discharge_date >= date '2023-10-01'
        )
),

classified_discharges as (
    select
        d.*,
        upper(rtrim(d.trust)) = 'LNWH' as is_lnwh,
        upper(rtrim(d.site)) = 'ST MARY''S LONDON HOSPITAL' as is_st_marys_london,
        decode(
            upper(rtrim(d.planned_discharge_pathway)),
            'PATHWAY 0', 'P0', 'PATHWAY 1', 'P1', 'PATHWAY 2', 'P2', 'PATHWAY 3', 'P3',
            'UNSTATED', 'Unknown', '', 'Unknown', null, 'Unknown',
            d.planned_discharge_pathway
        ) as planned_pathway_label,
        decode(
            upper(rtrim(d.actual_discharge_pathway)),
            'PATHWAY 0', 'P0', 'PATHWAY 1', 'P1', 'PATHWAY 2', 'P2', 'PATHWAY 3', 'P3',
            'UNSTATED', 'Unknown', '', 'Unknown', null, 'Unknown',
            d.actual_discharge_pathway
        ) as actual_pathway_label,
        case upper(rtrim(d.local_authority))
            when 'BRENT' then 'Brent'
            when 'HARROW' then 'Harrow'
            when 'HILLINGDON' then 'Hillingdon'
            when 'EALING' then 'Ealing'
            when 'HOUNSLOW' then 'Hounslow'
            when 'HAMMERSMITH AND FULHAM' then 'H&F'
            when 'HAMMERSITH & FULHAM' then 'H&F'
            when 'KENSINGTON & CHELSEA' then 'Kensington & Chelsea'
            when 'ROYAL BOROUGH OF KENSINGTON AND CHELSEA' then 'Kensington & Chelsea'
            when 'KENSINGTON AND CHELSEA' then 'Kensington & Chelsea'
            when 'WESTMINSTER' then 'Westminster'
            when 'WESTMINSTER CITY COUNCIL' then 'Westminster'
            else iff(d.local_authority is null, 'Unknown', 'Other')
        end as local_authority_label
    from discharges as d
),

dashboard_dimensions as (
    select
        admission_status,
        dateadd(day, 7 - dayofweekiso(admission_date), admission_date) as admission_weekend_date,
        date_trunc(month, admission_date) as admission_month,
        coalesce(criteria_to_reside, 'N/A') as criteria_to_reside,
        dateadd(day, 7 - dayofweekiso(criteria_date), criteria_date) as criteria_weekend_date,
        date_trunc(month, criteria_date) as criteria_month,
        discharge_confirmed,
        discharge_weekend_date,
        date_trunc(month, discharge_date) as discharge_month,
        planned_pathway_label as planned_discharge_pathway,
        actual_pathway_label as actual_discharge_pathway,
        case
            when is_lnwh and not is_st_marys_london then actual_pathway_label
            else planned_pathway_label
        end as derived_discharge_pathway,
        case
            when length_of_stay_days is null then 'Unknown'
            when length_of_stay_days >= 21 then '21+ days'
            when length_of_stay_days >= 14 then '14-20 days'
            when length_of_stay_days >= 7 then '7-13 days'
            when length_of_stay_days > 0 then '1-7 days'
            else '0 days'
        end as los_grouped,
        delay_days,
        case
            when delay_days is null then 'Unknown'
            when delay_days >= 21 then '21+ days'
            when delay_days >= 14 then '14-20 days'
            when delay_days >= 7 then '7-13 days'
            when delay_days > 0 then '1-7 days'
            else '0 days'
        end as delay_days_grouped,
        iff(is_lnwh and is_st_marys_london, 'ICHT', trust) as trust,
        decode(
            upper(rtrim(site)),
            null, 'Unknown',
            'CX', 'Charing Cross Hospital',
            'HH', 'Hammersmith Hospital',
            'SM', 'St Marys Hospital',
            'ST MARY''S LONDON HOSPITAL', 'St Marys Hospital',
            'QC', 'Queen Charlottes Hospital',
            'CHELSEA AND WESTMINSTER', 'Chelsea & Westminster Hospital',
            'WE', 'Western Eye Hospital',
            'NWL VIRTUAL HOSPITAL', 'Other',
            'LNWH OFFSITE CLINIC', 'Other',
            'WEST MIDDLESEX', 'West Middlesex Hospital',
            site
        ) as site,
        local_authority_label as local_authority,
        iff(local_authority_label in ('Unknown', 'Other'), 'Non-NWL', 'NWL') as "NWL/Non-NWL",
        case
            when sub_pathway ilike '%CHC%' then 'CHC'
            when sub_pathway is null then 'Unstated'
            else sub_pathway
        end as sub_pathway,
        iff(sub_pathway ilike '%Homeless%', 'Homeless', 'Other') as homeless,
        master_delay_reason,
        -- ERNI groups on these source fields as well as the displayed labels.
        classified_discharges.criteria_to_reside as criteria_to_reside_source,
        coalesce(upper(rtrim(classified_discharges.planned_discharge_pathway)), 'UNKNOWN') as planned_pathway_source,
        coalesce(upper(rtrim(classified_discharges.actual_discharge_pathway)), 'UNKNOWN') as actual_pathway_source
    from classified_discharges
)


select
    any_value(admission_status) as admission_status,
    admission_weekend_date,
    admission_month,
    any_value(criteria_to_reside) as criteria_to_reside,
    criteria_weekend_date,
    criteria_month,
    any_value(discharge_confirmed) as discharge_confirmed,
    discharge_weekend_date,
    discharge_month,
    any_value(planned_discharge_pathway) as planned_discharge_pathway,
    any_value(actual_discharge_pathway) as actual_discharge_pathway,
    any_value(derived_discharge_pathway) as derived_discharge_pathway,
    los_grouped,
    sum(delay_days) as delay_days,
    delay_days_grouped,
    any_value(trust) as trust,
    any_value(site) as site,
    any_value(local_authority) as local_authority,
    "NWL/Non-NWL",
    count(*) as activity,
    any_value(sub_pathway) as sub_pathway,
    homeless,
    any_value(master_delay_reason) as master_delay_reason
from dashboard_dimensions
group by
    upper(rtrim(admission_status)),
    admission_weekend_date,
    admission_month,
    upper(rtrim(criteria_to_reside_source)),
    criteria_weekend_date,
    criteria_month,
    upper(rtrim(discharge_confirmed)),
    discharge_weekend_date,
    discharge_month,
    planned_pathway_source,
    actual_pathway_source,
    upper(rtrim(planned_discharge_pathway)),
    upper(rtrim(actual_discharge_pathway)),
    upper(rtrim(derived_discharge_pathway)),
    los_grouped,
    delay_days_grouped,
    upper(rtrim(trust)),
    upper(rtrim(site)),
    upper(rtrim(local_authority)),
    "NWL/Non-NWL",
    upper(rtrim(sub_pathway)),
    homeless,
    upper(rtrim(master_delay_reason))
