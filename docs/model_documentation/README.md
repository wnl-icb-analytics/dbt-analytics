[Analyst guides](../README.md) | [Maintainer guides](../maintainers/README.md)

# Model notes and definitions

These notes explain the rules behind the reporting tables. Figures in
validation reports describe the data available when the checks ran.

## People and GP records

- [Demographics and changes in geographical coverage](dim_person_demographics_basic.md)
- [Appointment records and attendance rules](olids-appointments.md) and [where GP observations came from](olids-observation-provenance.md)
- [Cambridge Multimorbidity Score](ccms_overview.md) and [QAdmissions inputs and assumptions](qadmissions_input_features.md)
- [Tirzepatide candidate selection](tirzepatide.md)

## Registers and quality measures

- [Condition definitions](olids_ltc_condition_definitions.md), [register rules and QOF versions](../maintainers/ltc-registers.md) and [monthly membership](ltc-register-history.md)
- [NICE indicators](../nice-indicators.md), [historical calculations](../maintainers/nice-history-conventions.md) and [comparisons with published figures](../nice-benchmarks.md)
- [How LTC LCS handles empty test result headers](../maintainers/ltc_lcs_result_headers.md)

## Referrals, hospitals and diagnostics

- [GP referral requests](gp-referral-requests.md), [e-RS referrals](ers-referrals.md) and [links to appointments and hospital records](ers-appointments-and-acute-links.md)
- [e-RS field definitions](ers-field-mapping.md) and [validation checks](ers-analyst-validation.md)
- [Hospital activity in SUS](sus-models.md) and [imaging turnaround times](tat_turnaround_times.md)
- [Emergency care observations and assessments](ecds-observations-and-assessments.md), [measurement review](../ecds-measurement-review.md) and [comparison with QuickReport](../maintainers/ecds-quickreport-crosswalk-2026-09-15.md)

## Community and mental health services

- [Community Services Data Set (CSDS) overview](csds-domain-overview.md), [referrals and contacts](csds-referrals-contacts.md) and [currencies](csds-currency-models.md)
- CSDS checks on [activity](../maintainers/csds-activity-validation.md) and [clinical records](../maintainers/csds-clinical-validation.md)
- [Mental Health Services Data Set (MHSDS) overview](mhsds-domain-overview.md), [model relationships](mhsds-domain-models.md), [clinical records](mhsds-clinical-records.md), [currencies](mhsds-currency-models.md) and [assurance tests](../maintainers/mhsds-assurance-testing.md)
- [When a linked contact supplies a missing date](../maintainers/contact-linked-date-recovery.md)

## Shared data and commissioning

- [Events and clinical records across services](longitudinal-activity.md) and [checks on coverage and dates](../maintainers/longitudinal-activity-validation.md)
- [Code lists, labels and terminology](reference-catalogue.md)
- [SLAM contract data](../slam-data-guide.md)
