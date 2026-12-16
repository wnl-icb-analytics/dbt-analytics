{{ config(tags=['daily']) }}

-- Both ephemeral models read the same feed in this statement. Compare every
-- entry, including duplicate withdrawals, and return only an aggregate.
with entries as (
    select upper(trim(sk_patient_id)) as hx_id, enrolled_at, discharged_at, opt_out_flag, 1 as delta
    from {{ ref('raw_doccla_patient_list_share') }}
    union all
    select hx_id, enrolled_at, discharged_at, opt_out_flag, -1 as delta
    from {{ ref('stg_doccla_patient_list_share') }}
),
differences as (
    select sum(delta) as imbalance
    from entries
    group by hx_id, enrolled_at, discharged_at, opt_out_flag
    having sum(delta) <> 0
)
select count(*) as mismatched_groups
from differences
having count(*) > 0
