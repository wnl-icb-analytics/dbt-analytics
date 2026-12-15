{{ config(materialized = 'table') }}

Select *
FROM {{ ref('raw_ukhfd_gla_2024_housing_led_pop_proj_total_ward') }}