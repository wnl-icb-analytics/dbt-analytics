-- Living, currently registered NCL adults with secondary use allowed.
-- Clinical flags are current. The date shown ends the Complex Adults activity window.
-- Compile with dbt and run in Snowflake. Each scenario counts people once.
-- REGISTER_SIX uses MND_COD, MS_COD and PD_COD via the registers plus three Bristol lists.
-- ECL_SIX uses SNOMED descendants and the exact codes below for the same six conditions.
-- ECL_PROGRESSIVE_MS_ONLY narrows just the MS component. Huntington's is a separate extension.
-- These are working definitions. Palliative care is a proxy for approaching the end of life.
-- https://www.gov.uk/government/publications/adult-social-care-priorities-for-local-authorities-2027-to-2028/adult-social-care-priorities-for-local-authorities-2027-to-2028
-- CHC eligibility is not available in dbt. Absence of evidence is not ineligibility.
WITH
-- NHS England RightCare, p2. The toolkit names conditions, not a SNOMED definition.
-- https://www.england.nhs.uk/rightcare/wp-content/uploads/sites/40/2019/08/progressive-neuro-toolkit.pdf#page=2
-- Include each root. Expand its descendants only where the ECL uses <<.
-- <<37340000 also includes Bell's palsy, so use the generic code and four main forms.
-- https://www.mndassociation.org/sites/default/files/public/2026-06/introduction-to-motor-neurone-disease-guide.pdf#page=9
roots (condition_group, concept_id, descendants) AS (
    SELECT * FROM VALUES
        ('MND', 37340000, FALSE),  -- Motor neurone disease
        ('MND', 86044005, TRUE),   -- Amyotrophic lateral sclerosis
        ('MND', 54304004, FALSE),  -- Progressive bulbar palsy
        ('MND', 88923002, FALSE),  -- Progressive muscular atrophy
        ('MND', 81211007, TRUE),   -- Primary lateral sclerosis
        ('MS', 24700007, TRUE),
        ('Progressive MS', 816984002, TRUE),
        ('Parkinsons', 49049000, TRUE),
        ('MSA', 230297002, TRUE),  -- Multiple system atrophy
        ('PSP', 192976002, TRUE),  -- Progressive supranuclear palsy
        ('CBD', 18842008, TRUE),   -- Corticobasal degeneration
        ('Huntingtons', 58756001, TRUE)
),

neuro_codes AS (
    SELECT condition_group, concept_id::VARCHAR AS code
    FROM roots
    UNION
    SELECT r.condition_group, t.sub_type_id::VARCHAR
    FROM roots AS r
    INNER JOIN {{ ref('stg_nhsd_snomed_sct_transitive_closure') }} AS t
        ON r.concept_id = t.super_type_id AND r.descendants
    UNION
    SELECT 'Bristol atypical', code
    FROM {{ ref('stg_reference_combined_codesets') }}
    WHERE source = 'OPENCODELISTS'
        AND cluster_id IN (
            'BRISTOL/BURDEN_OF_NEURODEGENERATIVE_DISEASES_MULTIPLE_SYSTEM_ATROPHY_SNOMED',
            'BRISTOL/BURDEN_OF_NEURODEGENERATIVE_DISEASES_PROGRESSIVE_SUPRANUCLEAR_PALSY_SNOMED',
            'BRISTOL/BURDEN_OF_NEURODEGENERATIVE_DISEASES_CORTICOBASAL_DEGENERATION_SNOMED'
        )
),

neuro_evidence AS (
    SELECT
        o.person_id,
        BOOLOR_AGG(n.condition_group = 'Bristol atypical') AS bristol_atypical,
        BOOLOR_AGG(n.condition_group IN ('MND', 'Parkinsons', 'MSA', 'PSP', 'CBD')) AS ecl_non_ms,
        BOOLOR_AGG(n.condition_group = 'MS') AS ecl_ms,
        BOOLOR_AGG(n.condition_group = 'Progressive MS') AS ecl_progressive_ms,
        BOOLOR_AGG(n.condition_group = 'Huntingtons') AS ecl_huntingtons
    FROM {{ ref('stg_olids_observation') }} AS o
    INNER JOIN neuro_codes AS n ON o.mapped_concept_code = n.code
    WHERE COALESCE({{ observation_clinical_date('o') }}::DATE, o.date_recorded::DATE) <= CURRENT_DATE()
    GROUP BY o.person_id
),

adults AS (
    SELECT
        s.person_id,
        s.reporting_date AS activity_window_end,
        -- End of Life takes precedence over segment 7, so use both membership flags.
        s.is_complex_adult,
        s.is_end_of_life AS on_palliative_register,
        c.has_dementia,
        COALESCE(
            e.category IN ('MODERATE FRAILTY', 'SEVERE FRAILTY')
            OR f.latest_frailty_severity IN ('Moderate', 'Severe'),
            FALSE
        ) AS has_frailty,
        c.has_mnd,
        c.has_mnd OR c.has_multiple_sclerosis OR c.has_parkinsons
            OR COALESCE(n.bristol_atypical, FALSE) AS register_six,
        COALESCE(n.ecl_non_ms OR n.ecl_ms, FALSE) AS ecl_six,
        COALESCE(n.ecl_non_ms OR n.ecl_progressive_ms, FALSE) AS ecl_progressive_ms_only,
        COALESCE(n.ecl_huntingtons, FALSE) AS has_huntingtons
    FROM {{ ref('fct_person_segment') }} AS s
    INNER JOIN {{ ref('dim_person_secondary_use_allowed') }} AS allowed ON s.person_id = allowed.person_id
    INNER JOIN {{ ref('dim_person_conditions') }} AS c ON s.person_id = c.person_id
    LEFT JOIN {{ ref('fct_person_efi2') }} AS e ON s.person_id = e.person_id
    LEFT JOIN {{ ref('fct_person_frailty_register') }} AS f ON s.person_id = f.person_id
    LEFT JOIN neuro_evidence AS n ON s.person_id = n.person_id
    WHERE s.is_active AND NOT s.is_deceased AND s.age >= 18
),

options AS (
    SELECT
        person_id,
        activity_window_end,
        is_complex_adult,
        has_frailty OR has_dementia AS frailty_or_dementia,
        on_palliative_register,
        has_mnd AS mnd_only,
        register_six,
        register_six OR has_huntingtons AS register_six_plus_huntingtons,
        ecl_six,
        ecl_progressive_ms_only,
        ecl_six OR has_huntingtons AS ecl_six_plus_huntingtons
    FROM adults
    -- Every other adult is outside both cohorts in every scenario.
    WHERE is_complex_adult OR has_frailty OR has_dementia OR on_palliative_register
        OR register_six OR ecl_six OR ecl_progressive_ms_only OR has_huntingtons
),

cohorts AS (
    SELECT
        *,
        frailty_or_dementia OR on_palliative_register OR has_neuro AS in_priority
    FROM options
    UNPIVOT (has_neuro FOR neuro_definition IN (
        mnd_only, register_six, register_six_plus_huntingtons,
        ecl_six, ecl_progressive_ms_only, ecl_six_plus_huntingtons
    ))
),

totals AS (
    SELECT
        activity_window_end,
        neuro_definition,
        COUNT_IF(frailty_or_dementia) AS frailty_or_dementia_adults,
        COUNT_IF(frailty_or_dementia AND is_complex_adult) AS frailty_or_dementia_in_complex_adults,
        COUNT_IF(on_palliative_register) AS palliative_adults,
        COUNT_IF(on_palliative_register AND is_complex_adult) AS palliative_in_complex_adults,
        COUNT_IF(has_neuro) AS neurological_adults,
        COUNT_IF(has_neuro AND is_complex_adult) AS neurological_in_complex_adults,
        COUNT_IF(in_priority) AS priority_adults,
        COUNT_IF(is_complex_adult) AS complex_adults,
        COUNT_IF(in_priority AND is_complex_adult) AS in_both
    FROM cohorts
    GROUP BY activity_window_end, neuro_definition
)

SELECT
    *,
    priority_adults - in_both AS priority_only,
    complex_adults - in_both AS complex_only,
    ROUND(100 * in_both / NULLIF(priority_adults, 0), 1) AS pct_of_priority_in_complex_adults,
    ROUND(100 * in_both / NULLIF(complex_adults, 0), 1) AS pct_of_complex_adults_in_priority
FROM totals
ORDER BY neuro_definition
