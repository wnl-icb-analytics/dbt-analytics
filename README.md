# WNL ICB Analytics dbt Project

[![Last Commit](https://img.shields.io/github/last-commit/wnl-icb-analytics/dbt-analytics)](https://github.com/wnl-icb-analytics/dbt-analytics/commits/main)
[![Commit Activity](https://img.shields.io/github/commit-activity/m/wnl-icb-analytics/dbt-analytics)](https://github.com/wnl-icb-analytics/dbt-analytics/pulse)
[![Open PRs](https://img.shields.io/github/issues-pr/wnl-icb-analytics/dbt-analytics)](https://github.com/wnl-icb-analytics/dbt-analytics/pulls)
[![Merged PRs](https://badgen.net/github/merged-prs/wnl-icb-analytics/dbt-analytics)](https://github.com/wnl-icb-analytics/dbt-analytics/pulls?q=is%3Amerged)
[![Test Coverage](https://img.shields.io/endpoint?url=https://gist.githubusercontent.com/EddieDavison92/fe9920551839b7a85d0f47dfd527e62b/raw/coverage.json)](https://github.com/wnl-icb-analytics/dbt-analytics/actions/workflows/test-coverage.yml)
[![License](https://img.shields.io/badge/license-OGL%20v3%20|%20MIT-blue)](LICENSE)

This dbt project transforms WNL ICB healthcare data on Snowflake for analysis
and reporting.

The [analyst guides](docs/README.md) explain what each reporting schema covers
and how the tables fit together.

New to the project? Use the
[dbt onboarding courses and handbook](https://dbt-onboarding.vercel.app/).
Before changing a model, read the concise
[project conventions](PROJECT_CONVENTIONS.md). Setup and pull-request steps
are in [CONTRIBUTING.md](CONTRIBUTING.md).

## Aims

- **One definition per concept.** A register, indicator or activity measure
  is defined once, tested, and reused by every report, dashboard and partner
  dataset rather than rebuilt in each.
- **National definitions first.** Shared models follow published
  specifications (QOF business rules, NICE indicators, the NHS Data Model and
  Dictionary, ECDS) and document where they differ.
- **One WNL-wide platform.** Models are being extended to the whole WNL
  footprint, replacing legacy pipelines such as MAIN_DATA and the
  DATA_LAKE__NCL reporting objects.
- **Checked against published figures.** Outputs are compared with QOF,
  CVDPREVENT, the National Diabetes Audit, UKHSA and other NHS England
  publications, and gaps are documented (see
  [NICE indicator benchmarks](docs/nice-benchmarks.md)).
- **Open by default.** Code, rules and validation are public so other NHS
  organisations can reuse or challenge them. No patient data is committed.

## What's covered

- **Longitudinal patient record.** One cross-setting history per person from
  GP, SUS inpatient and outpatient, ECDS, MHSDS, CSDS and e-RS data:
  healthcare events (appointments, contacts, referrals, admissions,
  discharges) and clinical records (diagnoses, procedures, observations,
  medications), keeping the original coding and dates.
- **Primary care (OLIDS).** GP data modelled by clinical concept, read
  through national code clusters and our own ECL-defined SNOMED clusters:
  - around 130 observation concepts, such as blood pressure, HbA1c, lipids,
    eGFR and urine ACR, BMI, spirometry, screening and vaccinations, with
    full history alongside the latest value. Key measures such as HbA1c,
    blood pressure and eGFR also have units standardised, implausible values
    flagged and results categorised against clinical and QOF thresholds;
    others, such as blood glucose, keep their source units
  - around 35 medication groups, such as lipid-lowering, antihypertensives, SGLT2
    inhibitors, GLP-1 agonists, anticoagulants and valproate, plus
    polypharmacy
  - demographics, ethnicity, registration history, residence and geography,
    with demographics, registration and geography also tracked
  - status flags: carers, care home and hospice residents, homelessness,
    housebound status, looked-after children, pregnancy, smoking, alcohol
    and national data opt-out
- **Disease registers.** QOF v51 registers alongside NICE-defined and local
  registers such as multimorbidity, frailty, ADHD, autism, MASLD, sickle cell
  and familial hypercholesterolaemia: around 50 in all, combined per person. Most
  have recalculated monthly history, and the combined conditions view is
  tracked.
- **NICE indicators.** Around 150 person-level general practice indicators
  across diabetes, CVD, CKD, SMI, asthma, COPD, immunisation and prevention,
  current, recalculated by month and tracked, compared with published QOF
  and national figures.
- **Risk stratification.** Cambridge Multimorbidity Score (CCMS) and
  electronic Frailty Index 2 (eFI2) calculated from GP records, both tracked,
  with recalculated monthly history for eFI2; recorded QRisk scores, also
  tracked.
- **Population segmentation.** Each person with GP registration history
  placed in one of eight segments, with recalculated monthly and annual
  history, also tracked.
- **Immunisations.** The full routine childhood schedule (6-in-1, rotavirus,
  MenB, PCV, Hib/MenC, MMR/MMRV, 4-in-1 and adolescent doses) and adult
  shingles, pneumococcal and RSV vaccination, with eligibility, uptake and
  recalculated historical uptake.
- **Flu and COVID.** Seasonal campaign eligibility by clinical risk group
  and vaccination status for each campaign.
- **Other clinical programmes.** Long term conditions LCS case finding and
  outcomes, cancer screening, SMI physical health checks and valproate
  safety.
- **Secondary care.** SUS inpatient, outpatient and urgent and emergency care
  encounters, cancer waiting time pathways and waiting lists.
- **Mental health and community services.** MHSDS and CSDS referrals,
  contacts, caseloads, inpatient spells, Mental Health Act periods and
  currencies; MHSDS models use NHS England table numbers.
- **Resource and cost.** Cost and resource indices across settings.
- **Reference data.** NHS Data Dictionary code lists from UKHFD, clinical
  terminology and organisation hierarchies.
- **Semantic views.** Around 20 Snowflake semantic views (population,
  conditions, NICE indicators, prescribing, vaccinations, acute activity,
  MHSDS, CSDS) for BI and natural-language querying.

History above comes in two forms. **Recalculated** history (`_by_month`
models) re-runs today's rules over today's records at each past month-end, usually
the last 60, so later corrections change earlier months. **Tracked** history
(dbt snapshots) records what each build produced, so values stay as they were
seen at the time.

## Quick start

New to the project? Follow
[Set up your development environment](https://dbt-onboarding.vercel.app/practice/setup)
on the onboarding site. The short version:

```powershell
git clone https://github.com/wnl-icb-analytics/dbt-analytics && cd dbt-analytics

# Once per machine: allow local PowerShell scripts
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned

# Bootstrap: git hooks, dbt Fusion, Python tooling, .env (prompts on first run), dbt packages
.\start_dbt.ps1
dbt debug
```

dbt runs on the Fusion engine (installed by `start_dbt.ps1`), not a Python
package. `uv` is only needed for the Python helper scripts in `scripts/`.

See [CONTRIBUTING.md](CONTRIBUTING.md) for setup including commit signing.

## Codespaces

Cloud dev with no local install: add your Snowflake secrets once, including a
PAT (browser SSO can't complete inside a codespace), create a codespace, and Fusion + packages are set up
automatically. See **[Developing in GitHub Codespaces](docs/maintainers/codespaces.md)**.

## Helper scripts

| Script | Description |
|--------|-------------|
| `start_dbt.ps1` | Sets up the environment: Fusion if missing, git hooks, `.env`, Python tooling, dbt packages. Runs on terminal open. `start_dbt.sh` on macOS and Linux |
| `build_changed.ps1` | Builds only changed models (auto-detects from git diff) |

**Flags for `build_changed`:**

- `-u` upstream dependencies
- `-d` downstream dependents
- `-r` run only (no tests)
- `-t` test only
- `-Base <branch>` compare against another branch (default `main`)
- `-DryRun` print the dbt command without running it

## Common commands

The VS Code workspace runs `start_dbt.ps1` (Windows) or `start_dbt.sh` (macOS) when you open a terminal. On Linux, run `source start_dbt.sh` yourself; Codespaces doesn't need it.

| Command | Description |
|---------|-------------|
| `dbt compile -s model_name` | Compile a model without running it |
| `dbt show -s model_name --limit 20` | Execute the model query and preview rows in an approved human-controlled tool; a coding agent may use it only for a high-level, non-identifying aggregate, never to preview model rows |
| `dbt build -s model_name` | Build a model and run its tests |
| `dbt build -s +model_name` | Build a model with upstream dependencies |
| `dbt build -s model_name+` | Build a model and its downstream consumers |
| `dbt ls -s model_name+` | List downstream impact before a change |
| `dbt run -s tag:qof` | Run models by tag |
| `dbt docs generate && dbt docs serve` | Generate and view documentation |

## Project structure

```text
models/
├── sources/       # Generated and manual source declarations
├── raw/           # Generated 1:1 views of source data
├── staging/       # Required clean interface to raw data
├── reference/     # Shared derived reference datasets
├── modelling/     # Reusable transformations and domain rules
│   ├── acute/, community/, mental_health/, ers/, waiting_lists/, ...
│   ├── cross_system/
│   ├── olids/     # observations, medications, diagnoses, programmes
│   ├── population/
│   └── segmentation/
├── stat_models/   # Statistical models: CCMS, eFI2, QAdmissions, biomarker trajectories
├── reporting/     # Business-ready marts for direct analysis
├── semantic/      # Snowflake semantic views
├── published/     # Governed datasets for named products
└── partner/       # Governed partner datasets and access rules
```

Source data (mainly `DATA_LAKE`, `DATA_LAKE__NCL`, `UKHFD` and `Dictionary`) follows source
to raw to staging. Only staging models may
reference `raw_` models. Published, partner and semantic models serve downstream
consumers.

## Working conventions

Read [Project conventions](PROJECT_CONVENTIONS.md) before changing a model. It
defines model design, layer boundaries, naming, tests, performance and review
rules. See [Working with Sources](docs/maintainers/working-with-sources.md) for source
generation.

## Learning dbt

The [dbt onboarding site](https://dbt-onboarding.vercel.app/) contains interactive
courses on git, dbt and a first pull request, plus the project handbook. It is the
main learning guide for this project. You only need the `ANALYST` role to
follow along.

For general dbt learning: [dbt Fundamentals](https://learn.getdbt.com/courses/dbt-fundamentals-vs-code) | [dbt Learn catalog](https://learn.getdbt.com/catalog) | [dbt Documentation](https://docs.getdbt.com/) | [dbt Community Slack](https://www.getdbt.com/community/)

## Project reference

See the [model notes](docs/model_documentation/README.md) for definitions and
the [maintainer guides](docs/maintainers/README.md) for project setup and
validation. For individual tables and fields, search the
[model catalogue](https://dbt-onboarding.vercel.app/models).

| Resource | Description |
|----------|-------------|
| [Project conventions](PROJECT_CONVENTIONS.md) | Model contracts, layer boundaries, naming, tests and review checks |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Quick-start: setup, commit signing, workflow |
| [GitHub Codespaces](docs/maintainers/codespaces.md) | Cloud dev: add secrets, create a codespace, how auth works |
| [GitHub Actions](docs/maintainers/github-actions.md) | CI/CD pipelines, deployment, project automations |
| [Working with Sources](docs/maintainers/working-with-sources.md) | Adding sources, regenerating raw models, and handling drift |
| [SLAM Data](docs/slam-data-guide.md) | Source-to-staging methodology for the SLAM contract feeds |
| [SUS Models](docs/model_documentation/sus-models.md) | Secondary care (SUS) model structure |
| [LTC and QOF registers](docs/maintainers/ltc-registers.md) | Rule locations, version inventory and QOF upgrade checks |
| [Monthly LTC register history](docs/model_documentation/ltc-register-history.md) | Month-end membership, population, rebuilds and interpretation |
| [NICE general practice indicators](docs/nice-indicators.md) | Coverage, register mappings and reasons for indicators not built |
| [NICE indicator benchmarks](docs/nice-benchmarks.md) | Comparison with QOF and other published data, confidence and fixes |

Older learning guides now live in [docs/archive/](docs/archive/), superseded by the onboarding site.

## Architecture

### Database layers

| Layer | Purpose |
|-------|---------|
| DATA_LAKE, DATA_LAKE__NCL, UKHFD, Dictionary | Source data read by generated raw models |
| STAGING | Raw passthrough views (DBT_RAW) and cleaned source data (schema per source) |
| REFERENCE | Shared lookups, code lists, terminology and organisation data |
| MODELLING | Named, tested transformations and shared domain rules |
| STAT_MODELS | Statistical and risk models (CCMS, eFI2, QAdmissions) |
| REPORTING | Analytics-ready datasets with business metrics |
| REPORTING.SEMANTIC | Snowflake semantic views over established models |
| PUBLISHED_REPORTING__SECONDARY_USE | Population health and operational analytics |
| PUBLISHED_REPORTING__DIRECT_CARE | Direct care use; opt-out filtering not applied |
| PUBLISHED_REPORTING__PARTNER | Governed partner datasets |

Development uses `DEV__` prefixed databases (e.g., `DEV__MODELLING`). Seeds
always build to `DATA_LAKE__NCL.DBT_SEEDS`.

### Where models land in Snowflake

| Model Folder | Dev | Prod |
|--------------|-----|------|
| `models/raw/` | `DEV__STAGING.DBT_RAW` | `STAGING.DBT_RAW` |
| `models/staging/commissioning/csds/` | `DEV__STAGING.CSDS` | `STAGING.CSDS` |
| `models/staging/olids/` | `DEV__STAGING.OLIDS` | `STAGING.OLIDS` |
| `models/reference/organisation/` | `DEV__REFERENCE.ORGANISATION` | `REFERENCE.ORGANISATION` |
| `models/modelling/acute/` | `DEV__MODELLING.ACUTE` | `MODELLING.ACUTE` |
| `models/modelling/olids/diagnoses/` | `DEV__MODELLING.OLIDS_DIAGNOSES` | `MODELLING.OLIDS_DIAGNOSES` |
| `models/reporting/population/` | `DEV__REPORTING.POPULATION` | `REPORTING.POPULATION` |
| `models/reporting/olids/measures/` | `DEV__REPORTING.OLIDS_MEASURES` | `REPORTING.OLIDS_MEASURES` |
| `models/stat_models/EFI2/` | `DEV__STAT_MODELS.EFI2` | `STAT_MODELS.EFI2` |
| `models/semantic/` | `DEV__REPORTING.SEMANTIC` | `REPORTING.SEMANTIC` |
| `models/published/direct_care/olids/` | `DEV__PUBLISHED_REPORTING__DIRECT_CARE.OLIDS_*` | `PUBLISHED_REPORTING__DIRECT_CARE.OLIDS_*` |
| `models/partner/published_data/` | `DEV__PUBLISHED_REPORTING__PARTNER.PUBLISHED_DATA` | `PUBLISHED_REPORTING__PARTNER.PUBLISHED_DATA` |

**How it works:**

- **Database**: Set by `+database` in `dbt_project.yml`, prefixed with `DEV__` in dev
- **Schema**: Explicit `+schema` wins. Otherwise staging uses the source-system folder, reference the subfolder, `olids` and `cancer` use `{DOMAIN}_{SUBDOMAIN}` (`cancer` with a double underscore), published `olids` subfolders use `OLIDS_{SUBFOLDER}`, and other modelling and reporting domains use the domain folder. Anything else falls back to the profile schema (`DBT_DEV`/`DBT_PROD`)

The naming logic is in `macros/overrides/generate_database_name.sql` and `generate_schema_name.sql`.

### Technology stack

- **dbt Fusion engine:** Rust-based dbt runtime used locally and in GitHub Actions
- **Snowflake:** Cloud data warehouse
- **Python 3.11:** Helper scripts in `scripts/` only, not dbt

## Licence

Dual licensed under Open Government v3 & MIT. All code outputs subject to Crown Copyright.
