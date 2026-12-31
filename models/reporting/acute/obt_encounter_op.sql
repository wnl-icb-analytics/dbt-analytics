{{
    config(
        materialized='table'
    )
}}

-- Inherit the appointment columns. SUS attendance codes 5 and 6 mark attended activity.
select *
from {{ ref('obt_appointment_op') }}
where appointment_attended_or_dna in ('5', '6')
