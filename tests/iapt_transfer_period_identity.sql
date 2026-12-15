{{ config(tags=['reconciliation']) }}

-- A confirmed transfer cannot supply dates to a month recorded against another or unknown person.
select count(*) as periods_with_inherited_dates
from {{ ref('fct_iapt_referral_period') }} as p
inner join {{ ref('fct_iapt_referral') }} as r
    on p.referral_id = r.referral_id
inner join {{ ref('stg_iapt_referral_history') }} as h
    on p.submission_id = h.submission_id
    and p.referral_id = h.referral_id
where p.is_transfer_successor
    and (h.person_id is null or h.person_id is distinct from r.person_id)
    and (
        p.pathway_first_assessment_date is distinct from h.assessment_first_date
        or p.pathway_first_treatment_date is distinct from h.therapy_session_first_date
        or p.pathway_last_treatment_date is distinct from h.therapy_session_last_date
    )
having count(*) > 0
