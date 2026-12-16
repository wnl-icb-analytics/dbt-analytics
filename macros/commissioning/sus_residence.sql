{% macro sus_residence_lookups() %}
lsoa_imd_2025 as (
    select
        bridge.old_lsoa_code
        , case
            when count(*) = count(imd.imd_decile)
              and count(distinct imd.imd_decile) = 1
                then min(imd.imd_decile)
          end as unambiguous_imd_2025_decile
    from {{ ref('stg_ukhfd_old_lsoa_to_new_lsoa_map') }} as bridge
    left join {{ ref('imd_2025_lsoa_2021') }} as imd
        on bridge.new_lsoa_code = imd.lsoa_code
    group by bridge.old_lsoa_code
    ),
lsoa_2011_health_borough as (
    select
        bridge.old_lsoa_code
        , case
            when count(*) = count(health_borough.health_borough_name)
              and count(distinct health_borough.health_borough_name) = 1
                then min(health_borough.health_borough_name)
          end as unambiguous_health_borough_name
    from {{ ref('stg_ukhfd_old_lsoa_to_new_lsoa_map') }} as bridge
    left join {{ ref('wnl_health_borough_lsoa_2021') }} as health_borough
        on bridge.new_lsoa_code = health_borough.lsoa_2021_code
    group by bridge.old_lsoa_code
    )
{% endmacro %}

{% macro sus_residence_fields(lsoa_21, decile) %}
case
        when {{ lsoa_21 }} is not null
            then lsoa_21_health_borough.health_borough_name
        else lsoa_11_health_borough.unambiguous_health_borough_name
      end as residence_health_borough_name_at_event
    , {{ decile }} as imd_at_event
    , case
        when lsoa_21_imd.imd_decile is not null
            then lsoa_21_imd.imd_decile
        when lsoa_imd.unambiguous_imd_2025_decile is not null
            then lsoa_imd.unambiguous_imd_2025_decile
        when try_to_number({{ decile }})
             between 1 and 10
            then try_to_number({{ decile }})
      end as deprivation_decile_at_event
{% endmacro %}

{% macro join_sus_residence(lsoa_21, lsoa_11) %}
-- IMD 2025 is published on LSOA 2021; use the recorded 2021 area before the 2011 bridge.
left join {{ ref('imd_2025_lsoa_2021') }} as lsoa_21_imd
    on {{ lsoa_21 }} = lsoa_21_imd.lsoa_code

left join lsoa_imd_2025 as lsoa_imd
    on {{ lsoa_11 }} = lsoa_imd.old_lsoa_code

left join {{ ref('wnl_health_borough_lsoa_2021') }} as lsoa_21_health_borough
    on {{ lsoa_21 }} = lsoa_21_health_borough.lsoa_2021_code

left join lsoa_2011_health_borough as lsoa_11_health_borough
    on {{ lsoa_11 }} = lsoa_11_health_borough.old_lsoa_code
{% endmacro %}
