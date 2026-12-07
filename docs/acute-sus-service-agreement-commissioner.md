# SUS service-agreement commissioner in acute OBTs

## Change

The acute SUS OBT outputs expose `service_agreement_commissioner` for APC spells,
OP appointments, OP encounters and UEC attendances. The value comes directly
from the existing staged SUS field for the corresponding record and is not
re-derived in the OBT.

| Dataset | Staged source field |
| --- | --- |
| APC spell | `spell_commissioning_service_agreement_commissioner` |
| OP appointment | `appointment_commissioning_service_agreement_commissioner` |
| UEC attendance | `commissioning_service_agreement_commissioner` |

## How to interpret it

`service_agreement_commissioner` preserves the commissioner recorded in the SUS
service-agreement field. It is separate from `commissioner_code_at_event`,
which selects the Commissioner Assignment Method (CAM) commissioner when
available and otherwise falls back to the service-agreement commissioner. Keep
using `commissioner_code_at_event` for the existing event-level assignment; use
`service_agreement_commissioner` when comparing the source service-agreement
value with ERNI or another source. Either field may be null when SUS supplies
no value.

The staging models already trim whitespace, convert codes to upper case and
turn empty strings into nulls. The new OBT field preserves that standardised
source value without applying a new assignment rule.

## Reconciliation evidence

For APC spells across the common ERNI snapshot period (December 2024, partial,
to October 2026), the nine-code commissioner cohort counted 1,348,490 Snowflake
service-agreement rows and 1,348,232 ERNI rows: 258 more in Snowflake (about
0.02%). For April to October 2026, the counts were 434,284 and 434,279: five
more in Snowflake.

Using the existing CAM-first `commissioner_code_at_event` instead gave 1,378,638
Snowflake rows over the common period (30,406 more than ERNI, about 2.26%), and
442,464 for April to October 2026 (8,185 more). This supports exposing the raw
service-agreement value for like-for-like reconciliation. These are aggregate
counts for the stated cohort and dates; they do not establish exact row-level
matching or explain all remaining differences.
