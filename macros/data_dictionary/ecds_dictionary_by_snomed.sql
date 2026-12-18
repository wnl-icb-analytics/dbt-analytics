{% macro ecds_dictionary_by_snomed(dictionary) %}
(
    select *
    from {{ dictionary }}
    where snomed_code is not null
    qualify row_number() over (
        partition by snomed_code
        order by
            -- Retired codes still describe historical attendances.
            case
                when valid_from::date > current_date() then 2
                when dv_is_active = 1 and (valid_to is null or valid_to::date >= current_date()) then 0
                else 1
            end
            , valid_from desc nulls last
            , valid_to desc nulls first
            , ecds_unique_id
    ) = 1
)
{% endmacro %}
