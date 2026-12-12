[Reporting schemas](README.md)

# Residents and registered patients in West and North London

A person who lives in Barnet and goes to a GP in Camden belongs to Barnet
in a report about residents and Camden in a report about practice lists.
Both boroughs appear on the same row in
`REPORTING.POPULATION.dim_person_demographics_basic`.

This table brings together the Personal Demographics Service (PDS), hospital
records and national ethnicity data. It covers North Central London (NCL)
and North West London (NWL), together known as West and North London (WNL).
It keeps people who have moved away or died, so the whole table is too
broad for a count of today's population.

| Population | Which rows to keep | Borough to use |
|---|---|---|
| People living in WNL | `flag_current_resident` is true | `residence_borough`, based on the home address |
| People registered with a WNL GP | `flag_current_registered` is true | `registered_borough`, based on the practice's commissioning area |

Both flags use current PDS records and exclude people with a death recorded
in PDS. A person can qualify for either group, both or neither. For people
who live **or** are registered in WNL, keep each person once if either flag
is true. Adding the two totals counts many people twice.

## Adding a borough to activity

There is one row per person, identified by `sk_patient_id`. The same field
appears on [hospital records](acute.md) and in [activity across services](cross-system.md).
A person with several admissions will have the same borough against every
admission if you use this table. That answers "Where do these patients live
now?" Someone may have lived elsewhere when they went into hospital.

`dim_snapshot_person_pds_demographics` keeps a separate row for each person
and `snapshot_date` at the last five 31 March dates. Select one date before
counting people. The local population flags here cover NCL. Using them for
a WNL trend would leave out NWL. The [population notes](model_documentation/dim_person_demographics_basic.md)
explain which sources supply each field.

## Comparing a practice list

For work based on the GP clinical record, go to [OLIDS](olids-people.md).
The GP data here cover NCL. A person registered in NWL can appear in the
WNL figures without any corresponding GP appointments or conditions in OLIDS.
