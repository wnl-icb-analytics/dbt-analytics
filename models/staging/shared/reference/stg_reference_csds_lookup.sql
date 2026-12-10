-- The source sheet includes fully blank rows; they carry no lookup entry.
select
    csds_fieldname
    , simpletable_fieldname
    , code
    , description
from {{ ref('raw_reference_csds_lookup') }}
where coalesce(csds_fieldname, simpletable_fieldname, code, description) is not null
