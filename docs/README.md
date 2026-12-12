# Analyst guides

Most of the tables you'll use are in `REPORTING`. Each group of tables
is called a schema. For example, `ACUTE` holds hospital records. You can
look up an outpatient attendance there. If the hospital recorded a matching
booking reference, `ERS` can show what happened to the original referral.

[Finding your way around Snowflake](layers.md) explains the layers and
follows a GP measure through to the figures in a dashboard. If you already
know the table name, the [model catalogue](https://dbt-onboarding.vercel.app/models)
lists its fields.

## People and GP records

West and North London (WNL) includes North Central London (NCL) and
North West London (NWL). The GP records in the One London Integrated
Data Set (OLIDS) here cover NCL. The wider population tables cover both.

| Guide | Schemas in `REPORTING` |
|---|---|
| [Residents and registered patients](population.md) | `POPULATION` |
| [GP practice lists and changes of practice](olids-people.md) | `OLIDS_PERSON_STATUS`, `OLIDS_PERSON_DEMOGRAPHICS`, `OLIDS_ORGANISATION`, `OLIDS_PERSON_ANALYTICS` |
| [GP appointments, access and clinical records](olids-activity.md) | `OLIDS_GP_ACCESS`, `OLIDS_APPOINTMENTS`, `OLIDS_HEALTHCARE_EVENTS`, `OLIDS_CLINICAL_RECORDS` |
| [Long-term condition registers and checks on care](olids-registers.md) | `OLIDS_DISEASE_REGISTERS`, `OLIDS_DEFINITIONS`, `OLIDS_MEASURES` |
| [Vaccination campaigns and case finding](olids-programme.md) | `OLIDS_PROGRAMME` |
| [Population segments, frailty and risk scores](segmentation.md) | `SEGMENTATION`, `RISK_STRATIFICATION` |
| [Myria patient and comparison groups](segmentation.md#myria-patient-and-comparison-groups) | `MYRIA` |
| [Care needs and gaps in care](cltcs.md) | `CLTCS` |

Before using GP data for planning or reporting, check
[how patient opt-outs affect the figures](layers.md#using-gp-data-for-reporting).

## Referrals and care

| Guide | Schemas in `REPORTING` |
|---|---|
| [GP referrals, e-RS requests and bookings](ers.md) | `OLIDS_REFERRALS`, `ERS` |
| [Waiting lists and cancer pathways](waiting-lists.md) | `WAITING_LISTS`, `CANCER__CWT_PATHWAY` |
| [Outpatients, A&E and hospital stays](acute.md) | `ACUTE` |
| [Community referrals, teams and contacts](community.md) | `COMMUNITY` |
| [Council records of adult social care](community.md#adult-social-care) | `ADULT_SOCIAL_CARE` |
| [Mental health care, admissions and ward stays](mental-health.md) | `MENTAL_HEALTH` |
| [Activity across services](cross-system.md) | `CROSS_SYSTEM` |
| [Costs and the resource index](costs.md) | `CROSS_SYSTEM`, `OLIDS_PERSON_ANALYTICS` |

## Checking a report

[Data coverage and codes](data-quality.md) explains how to check for
late submissions in `REPORTING.DATA_QUALITY` and look up codes in `REFERENCE`.

The [model notes](model_documentation/README.md) give the detailed definitions,
including [NICE indicators](nice-indicators.md) and [comparisons with published figures](nice-benchmarks.md).
For changes to the project, use the [maintainer guides](maintainers/README.md).
