[Analyst guides](../README.md) | [Model notes and definitions](../model_documentation/README.md)

# Maintainer guides

Start with the [contribution guide](../../CONTRIBUTING.md) for local setup
and the [project conventions](../../PROJECT_CONVENTIONS.md) for model design,
builds and tests.

## Development and deployment

- [Working in GitHub Codespaces](codespaces.md)
- [Adding and updating sources](working-with-sources.md)
- [GitHub Actions and deployment](github-actions.md)
- [How acute reporting tables are built](acute-reporting-table-materialisation.md)

## GP registers and measures

- [Register definitions in code and QOF upgrades](ltc-registers.md)
- [Historical NICE indicator calculations](nice-history-conventions.md)
- [Empty test result headers in LTC LCS](ltc_lcs_result_headers.md)

## Checking activity and clinical records

- Community services checks on [activity](csds-activity-validation.md) and [clinical records](csds-clinical-validation.md)
- [Mental health assurance tests](mhsds-assurance-testing.md)
- [When a linked contact supplies a missing date](contact-linked-date-recovery.md)
- [Event and clinical record checks across services](longitudinal-activity-validation.md)
- [Emergency care measurements compared with QuickReport](ecds-quickreport-crosswalk-2026-09-15.md)

## Earlier decisions

- [Commissioning schema changes](commissioning-schema-reorganisation.md)
- [Keeping historical versions of person records and monthly counts](person-scd2-snapshots-plan.md)
- [Archived learning guides](../archive/README.md) and the [current dbt handbook](https://dbt-onboarding.vercel.app/)
