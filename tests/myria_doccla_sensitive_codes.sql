{{ config(tags=['daily']) }}

-- DAR067 Q2.5. Check the four former OLIDS refsets before publishing.
-- The expression hash fixes the definition while Ontoserver refreshes membership.
select count(*) as codes
from {{ ref('stg_reference_ecl_cache') }}
where cluster_id = 'SENSITIVE_CODES'
having count(*) = 0
    or count(*) <> count(distinct trim(code))
    or count(*) <> count(case when
        system = 'http://snomed.info/sct'
        and trim(code) rlike '[0-9]+'
        and ecl_expression_hash = '29dccc39a620ef55b389f2dc755a0bb27c60f1b2207fdad203188e259ef67f0c'
    then 1 end)
