{{
    config(
        materialized='view',
        tags=['fa_checks'])
}}

with latestmonth as (
select provider_code, fy_month_submitted as financial_month
FROM {{ ref('int_fa_lsacm_monthly_sub_ytd_latest') }}
--FROM MODELLING.CONTRACTING.INT_FA_LSACM_MONTHLY_SUB_YTD_LATEST
)
--get POD activity and plan from LSACM YTD.
,sub_plan as (
    SELECT
        'SUB' AS sub_record,
        fa.provider_code,
        fa.provider_shorthand,
        l.financial_month as Latest_month,
        fa.comm_group,
        fa.commissioned_service_category_code,
        CONCAT(fa.commissioned_service_category_code, ' - ', fa.cscc_name) as commissioned_service,
        fa.point_of_delivery_code,
        SUM(fa.activity_plan) AS activity_plan_sub,
        SUM(fa.price_plan) AS price_plan_sub
        FROM {{ ref('int_fa_lsacm_activity_plan_ytd') }} fa
        --FROM MODELLING.CONTRACTING.INT_FA_LSACM_activity_plan_YTD fa
       INNER JOIN latestmonth l on fa.provider_code = l.provider_code and fa.financial_month <= l.financial_month
        WHERE fa.comm_group = 'WNL' and provider_type = 'WNL'
        GROUP BY ALL
)
---get POD activity and plan from IAP plans submitted 202627 YTD.
,iap_plan as (
SELECT
        'IAP' AS iap_record,
        iap.provider_code,
        iap.source_provider as provider_shorthand,
        'WNL' AS comm_group,
        iap.commissioned_service_category_code,
        CONCAT(iap.commissioned_service_category_code, ' - ', REGEXP_REPLACE(
    INITCAP(LOWER(cs.short_description)),
    '\\bNhs\\b','NHS')) as commissioned_service,
        UPPER(iap.point_of_delivery_code) as point_of_delivery_code,
        max(iap.financial_month) as latest_month,
        SUM(iap.contract_monitoring_planned_activity) AS activity_plan_iap,
        SUM(iap.contract_monitoring_planned_price) AS price_plan_iap
        FROM {{ ref('stg_reference_combined_contract_iap_202627') }} iap
        --FROM STAGING.REFERENCE.STG_REFERENCE_COMBINED_CONTRACT_IAP_202627 iap
        INNER JOIN latestmonth l on iap.provider_code = l.provider_code and iap.financial_month <= l.financial_month
        LEFT JOIN {{ ref('nhs_dd_commissioned_service_category') }} cs on iap.commissioned_service_category_code = cs.code
        --LEFT JOIN REFERENCE.DATA_DICTIONARY.NHS_DD_COMMISSIONED_SERVICE_CATEGORY cs on iap.commissioned_service_category_code = cs.code
        WHERE iap.commissioner_code IN ('07X','07M','07P','07W','07Y','07R','08H','08D','08C','08E','08G','08Y','09A','W2U3Z','Z9B2Z','Y05','T04','93C','QMJ','QRV','QWL')
        GROUP BY ALL
)
--FULL OUTER JOIN to account for any differences in POD between the 2 sources. For non LNWH providers
 ,final as (
SELECT
    COALESCE(s.provider_shorthand, i.provider_shorthand) AS provider_shorthand,
    COALESCE(s.latest_month, i.latest_month) AS latest_month,
    COALESCE(s.commissioned_service, i.commissioned_service) AS commissioned_service,
    COALESCE(
        s.commissioned_service_category_code,
        i.commissioned_service_category_code
    ) AS commissioned_service_category_code,
    COALESCE(
        s.point_of_delivery_code,
        i.point_of_delivery_code
    ) AS point_of_delivery_code,
    CASE
        WHEN s.sub_record IS NULL THEN 'Missing in SUB'
        WHEN i.iap_record IS NULL THEN 'Missing in IAP'
        WHEN s.point_of_delivery_code = i.point_of_delivery_code THEN 'Matched'
        ELSE 'POD Mismatch'
    END AS pod_match,
    s.activity_plan_sub,
    i.activity_plan_iap,
    --diff should be ACM-IAP/IAP
    s.activity_plan_sub - i.activity_plan_iap AS diff_activity,
    (s.activity_plan_sub - i.activity_plan_iap)/ NULLIF(i.activity_plan_iap, 0) * 100 AS diff_activity_pct,
    s.price_plan_sub,
    i.price_plan_iap,
    s.price_plan_sub - i.price_plan_iap AS diff_price,
    (s.price_plan_sub - i.price_plan_iap) / NULLIF(i.price_plan_iap, 0) * 100 AS diff_price_pct
    --exclude LNWH from the join
FROM ( SELECT *  FROM sub_plan  WHERE provider_shorthand <> 'LNWH') s
FULL OUTER JOIN ( SELECT *  FROM iap_plan  WHERE provider_shorthand <> 'LNWH') i
    ON s.provider_shorthand = i.provider_shorthand
    AND (
        s.point_of_delivery_code = i.point_of_delivery_code
        OR (
            s.point_of_delivery_code IS NULL
            AND i.point_of_delivery_code IS NULL
        )
    )
    AND s.commissioned_service_category_code
        = i.commissioned_service_category_code
)
--create Sub CTE for LNWH only
,lnwh_sub as (
    SELECT
        provider_shorthand,
        MAX(latest_month) AS latest_month,
        point_of_delivery_code,
        SUM(activity_plan_sub) AS activity_plan_sub,
        SUM(price_plan_sub) AS price_plan_sub
    FROM sub_plan
    WHERE provider_shorthand = 'LNWH'
    GROUP BY
        provider_shorthand,
        point_of_delivery_code
)
--create Sub CTE for LNWH only
,lnwh_iap as (
    SELECT
        provider_shorthand,
        MAX(latest_month) AS latest_month,
        point_of_delivery_code,
        SUM(activity_plan_iap) AS activity_plan_iap,
        SUM(price_plan_iap) AS price_plan_iap
    FROM iap_plan
    WHERE provider_shorthand = 'LNWH'
    GROUP BY
        provider_shorthand,
        point_of_delivery_code
)
--combine SUB and IAP for LNWH only
,lnwh_final as (
SELECT
    COALESCE(s.provider_shorthand, i.provider_shorthand) AS provider_shorthand,
    COALESCE(s.latest_month, i.latest_month) AS latest_month,
    NULL AS commissioned_service,
    NULL AS commissioned_service_category_code,
    COALESCE(
        s.point_of_delivery_code,
        i.point_of_delivery_code
    ) AS point_of_delivery_code,
    CASE
        WHEN s.provider_shorthand IS NULL THEN 'Missing in SUB'
        WHEN i.provider_shorthand IS NULL THEN 'Missing in IAP'
        ELSE 'Matched'
    END AS pod_match,
    s.activity_plan_sub,
    i.activity_plan_iap,
    --diff should be ACM-IAP/IAP
    s.activity_plan_sub - i.activity_plan_iap AS diff_activity,
    (s.activity_plan_sub - i.activity_plan_iap)/ NULLIF(i.activity_plan_iap, 0) * 100 AS diff_activity_pct,
    s.price_plan_sub,
    i.price_plan_iap,
    s.price_plan_sub - i.price_plan_iap AS diff_price,
    (s.price_plan_sub - i.price_plan_iap) / NULLIF(i.price_plan_iap, 0) * 100 AS diff_price_pct
FROM lnwh_sub s
FULL OUTER JOIN lnwh_iap i
    ON s.provider_shorthand = i.provider_shorthand
    AND (
        s.point_of_delivery_code = i.point_of_delivery_code
        OR (
            s.point_of_delivery_code IS NULL
            AND i.point_of_delivery_code IS NULL
        )
    )
)

SELECT *
FROM final

UNION ALL

SELECT *
FROM lnwh_final