-- Live dictionaries can contain just one version, leaving the selection rule untested.
with dictionary as (
    select
        column1 as snomed_code
        , column2 as ecds_unique_id
        , column3 as dv_is_active
        , dateadd(day, column4, current_date()) as valid_from
        , dateadd(day, column5, current_date()) as valid_to
    from values
        ('current', 'active', 1, -30, null)
        , ('current', 'expired', 1, -20, -1)
        , ('current', 'inactive', 0, -10, null)
        , ('current', 'future', 1, 1, null)
        , ('retired', 'older', 0, -40, -31)
        , ('retired', 'last', 0, -30, -5)
        , ('tied', 'b', 1, -10, null)
        , ('tied', 'a', 1, -10, null)
),

expected as (
    select column1 as snomed_code, column2 as expected_id
    from values ('current', 'active'), ('retired', 'last'), ('tied', 'a')
)

select e.snomed_code
from expected as e
left join {{ ecds_dictionary_by_snomed('dictionary') }} as d using (snomed_code)
group by e.snomed_code, e.expected_id
having count(d.ecds_unique_id) <> 1 or min(d.ecds_unique_id) <> e.expected_id
