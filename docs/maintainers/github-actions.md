# GitHub Actions

GitHub Actions provides static checks, compilation, merge-queue validation,
production deployment and project-board updates.

## Pull request checks

The checks depend on which files changed and which labels the author applied.

| Workflow | What it does |
|----------|--------------|
| `auto-author-assign.yml` | Assigns the pull request author |
| `pr-title.yml` | Checks the title against Conventional Commits (`feat`, `fix`, `docs`, `refactor`, `test`, `chore`, `perf`, `ci`). Source-sync pull requests (`chore/source-sync-*` branches or the `source-sync` label) skip the check |
| `dbt-code-quality.yml` | Checks hardcoded relations, raw/source layer boundaries, model descriptions, test coverage, code cluster tests and declared primary keys |
| `dbt-compile.yml` | Runs Fusion compile against development metadata |
| `model-ownership.yml` | Comments when changed models lack ownership metadata |
| `model-primary-keys.yml` | Suggests primary keys supported by existing tests on changed models |
| `dbt-pr-validation.yml` | Reports that runtime validation will run in the merge queue, or builds in development once when the `❄️snowflake-ci` label is added. The `🔄full-refresh` label adds `--full-refresh` |

The staging-reference check enforces the raw boundary in changed models. Staging
may use `ref()` to a generated raw model but not `source()`; every other
hand-written layer may use neither. Unrelated legacy models remain outside the
pull request.

CodeRabbit also reviews draft and ready pull requests against
`.coderabbit.yaml` and `PROJECT_CONVENTIONS.md`. It comments but does not
submit a formal request-changes review. Human reviewers decide whether findings
are resolved and must not merge a pull request with an unresolved data-safety
finding.

## Merge-queue validation

Selecting **Merge when ready** creates a merge-queue candidate. Required checks
then validate the exact commit GitHub would merge:

- `dbt-compile.yml` compiles against production metadata.
- `dbt-pr-validation.yml` compiles against production metadata, fetches the last
  deployed manifest and builds changed nodes and the nodes on paths between
  them in Snowflake development. Unselected parents defer to production.
- Both PR validation and partial production builds include the UEC encounter
  parent when either UEC diagnosis or procedure codes are selected. They skip
  `reconciliation` tests because the tables being compared can be out of sync.
  Scheduled and full builds run these tests.
- When no deployed manifest exists, validation builds the directly changed dbt
  nodes rather than the full project.

To validate a pull request in development before queueing it, add the
`❄️snowflake-ci` label. The workflow merges current `main` into the pull request
head, builds it the same way and removes the label. The result appears as a
separate `DEV build (snowflake-ci)` check that does not block merging. Later
commits are not rebuilt; add the label again to repeat the build. Fork pull
requests are excluded. Stacked pull requests can use the label; their build
includes the pull requests beneath them.

### Full refresh

Add the `🔄full-refresh` label when a change needs incremental models rebuilt
from scratch, such as new columns on an append-only model. The label stays on
the pull request, and these builds add `--full-refresh`:

- the `❄️snowflake-ci` development build;
- merge-queue validation, when any pull request in the candidate has the label;
- the production deployment, when any pull request in the push has the label.

The flag applies to the whole selection, so production also rebuilds
downstream incremental models. Models configured with `full_refresh=false`,
such as the CLTCS monthly captures, keep their history. Builds without the
label stay incremental.

Merge-queue, label and manual runtime builds run one at a time because they
share development relations. They do not publish deployment state.

## Production deployment

`dbt-deploy.yml` runs after dbt changes merge to `main`, or on manual dispatch.
The workflow compiles the project with Fusion and fetches the last deployed
manifest. It builds `state:modified+` in production, including downstream
consumers. A manual run or a missing manifest triggers a full build.

The workflow reports failures through a GitHub issue. A failed build after
compilation still advances the baseline. A compile failure leaves the
previous baseline in place.

State-based deployments also select `tag:indicator_definitions+` when
indicator definitions change or the previous build did not succeed.

A commit or pull-request title containing `[skip deploy]` or `[skip-deploy]`
skips the automatic production deployment. The `🔄full-refresh` label adds
`--full-refresh` to the state-based build (see [Full refresh](#full-refresh)). Scheduled runs do not advance the
deployment-state manifest.

## Other workflows

| Workflow | Trigger and purpose |
|----------|---------------------|
| `dbt-scheduled.yml` | Snowflake tasks trigger scheduled builds by dispatching this workflow. It can also run manually. |
| `dbt-docs.yml` | Publishes the [model catalogue](https://dbt-onboarding.vercel.app/models) on relevant changes to `main` or manual dispatch. Editing Markdown under `docs/` alone does not trigger it. |
| `test-coverage.yml` | Updates the model test-coverage badge after model changes on `main` |
| `project-status-in-progress.yml` | Moves referenced issues to In Progress after branch pushes |
| `project-status-blocked.yml` | Moves issues labelled Blocked to Blocked |
| `project-status-review.yml` | Moves ready pull requests with reviewers to Code Review |
| `changelog-refresh.yml` | Asks the onboarding changelog to refresh after a merge to `main` |

## Credentials

Runtime dbt workflows use the Snowflake service account through repository
secrets:

- `SNOWFLAKE_ACCOUNT`
- `SNOWFLAKE__USERNAME`
- `SNOWFLAKE__PRIVATE_KEY`
- `SNOWFLAKE__PASSPHRASE`

Project-board automation uses `PROJECT_TOKEN`; the coverage badge uses
`GIST_TOKEN`. The changelog refresh uses the `CHANGELOG_REVALIDATE_SECRET`
secret, which must match the onboarding site's Vercel variable of the same
name. The optional `CHANGELOG_SITE_URL` repository variable points it at
another deployment; it defaults to `https://dbt-onboarding.vercel.app` and
must use `https://`, because the secret is sent as a bearer token.
Workflows write private keys only for the current job and remove them in an
`always()` cleanup step.
