{{
    config(
        description="Raw layer: GLA 2024 Housing Led Population Projection Totals by Ward, Sex, Variant years 2011 to 2051.. 1:1 passthrough with cleaned column names. \nSource: UKHFD.GLA_Housing_Led_Pop_Proj.fact_Core_Var_Population_Totals_Ward \ndbt: source(''ukhfd_gla_2024_housing_led_pop_proj'', ''total_ward'') \nColumns:\n  Release_Date -> release_date\n  Projection_Base_Year -> projection_base_year\n  Population_Year -> population_year\n  GSS_Code -> gss_code\n  Area_Code -> area_code\n  Component -> component\n  Variant -> variant\n  Sex -> sex\n  Age -> age\n  Population_Estimate_Or_Projection_Value -> population_estimate_or_projection_value\n  Population_Estimate_Or_Projection_Value_Str -> population_estimate_or_projection_value_str\n  Effective_Snapshot_Date -> effective_snapshot_date\n  DataSourceFileForThisSnapshot_Version -> data_source_file_for_this_snapshot_version\n  Report_Period_Length -> report_period_length\n  Unique_ID -> unique_id\n  AuditKey -> audit_key"
    )
}}
select
    "Release_Date" as release_date,
    "Projection_Base_Year" as projection_base_year,
    "Population_Year" as population_year,
    "GSS_Code" as gss_code,
    "Area_Code" as area_code,
    "Component" as component,
    "Variant" as variant,
    "Sex" as sex,
    "Age" as age,
    "Population_Estimate_Or_Projection_Value" as population_estimate_or_projection_value,
    "Population_Estimate_Or_Projection_Value_Str" as population_estimate_or_projection_value_str,
    "Effective_Snapshot_Date" as effective_snapshot_date,
    "DataSourceFileForThisSnapshot_Version" as data_source_file_for_this_snapshot_version,
    "Report_Period_Length" as report_period_length,
    "Unique_ID" as unique_id,
    "AuditKey" as audit_key
from {{ source('ukhfd_gla_2024_housing_led_pop_proj', 'total_ward') }}
