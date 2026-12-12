# Cambridge Multimorbidity Score

## Purpose

The modified Cambridge Multimorbidity Score (CCMS) gives a single weighted
score for each eligible person whose minimum possible age is at least 16.
See [population groups and risk scores](../segmentation.md)
for how to interpret this alongside other measures.

The [migration from the London AIC implementation](https://github.com/wnl-icb-analytics/dbt-analytics/pull/751)
brought the calculation into this project.

## Outstanding issues
- There is a dependency on an AIC S3 bucket of definitions for the staged CCMS code lists (`stg_common_ccmc_snomed`, `stg_common_ccmc_dmd`) that should be reviewed.
- Exact model version that the weights are taken from must be confirmed with the AIC centre
- Local unit testing

## Relevant literature
- Reference for the modified score with 21 conditions, Tsang et al. (2023) *Development of a modified Cambridge Multimorbidity Score for use with SNOMED CT: an observational English primary care sentinel network study* [Full text](https://pmc.ncbi.nlm.nih.gov/articles/PMC10170523/)
- Original CCMS: Payne et al., (2020) *Development and validation of the Cambridge Multimorbidity Score* [Full text](https://www.cmaj.ca/content/192/5/E107)

## How the models fit together
The pipeline uses staged CCMS codelists (`stg_common_ccmc_snomed`, `stg_common_ccmc_dmd`) and OLIDS observations/medication data.

1. `int_ccms_medication_orders_all` and `int_ccms_medication_orders`
   - The first model selects orders on the CCMS dm+d code lists.
   - The second applies a 12-month lookback except for lithium, which uses all available history.

2. `int_ccms_intermediate_flags`
   - Creates one row per eligible person with raw binary flags from:
     - SNOMED observation signals
     - Medication thresholds
     - eGFR logic (the lowest value on each of the two most recent measurement days must be below 60)
   - Applies CCMS lookback rules (mixed 12-month, 5-year, and all-time logic depending on condition).
   - Filters cohort to >= 16 years

3. `int_ccms_final_flags`
   - Maps raw flags into Cambridge condition groupings used for scoring.
   - Combines related clinical and medication proxies into the final set of score inputs.

4. `int_ccms_score`
   - Applies the [local weights](../../models/stat_models/CCMS/int_ccms_score.sql) to the 21 condition flags.
   - Outputs a person-level `cambridge_comorbidity_score`.

5. `dim_person_ccms`
   - One score per eligible person linked to `dim_person`. The table does not
     restrict results to current registrations or apply opt-outs. For secondary
     use, keep only people in `dim_person_secondary_use_allowed`.