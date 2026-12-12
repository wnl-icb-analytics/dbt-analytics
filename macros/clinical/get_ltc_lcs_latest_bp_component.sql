{% macro get_ltc_lcs_latest_bp_component(inclusion_valuesets, clinic_valueset, home_valueset) %}

-- Rank before testing the setting. The same observation can match both settings.
select
    latest.person_id,
    max(iff(
        matched.valueset_id = '{{ clinic_valueset }}'
        or upper(matched.valueset_friendly_name) = upper('{{ clinic_valueset }}'),
        latest.result_value, null
    )) as clinic_value,
    max(iff(
        matched.valueset_id = '{{ home_valueset }}'
        or upper(matched.valueset_friendly_name) = upper('{{ home_valueset }}'),
        latest.result_value, null
    )) as home_value
from ({{ ltc_lcs_latest_inclusion_record(inclusion_valuesets) }}) as latest
inner join ({{ get_ltc_lcs_observations(clinic_valueset ~ ',' ~ home_valueset) }}) as matched
    on latest.observation_id = matched.observation_id
group by latest.person_id

{% endmacro %}
