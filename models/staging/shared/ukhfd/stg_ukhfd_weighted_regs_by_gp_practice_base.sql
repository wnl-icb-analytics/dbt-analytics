-- UKHFD GP need-index base values. One row per practice, metric and base year.
--
-- Source: UKHFD.Comm_Allocations.fact_Weighted_Regs_By_GP_Practice
--   source('ukhfd_comm_allocations', 'weighted_regs_by_gp_practice')
--   -> raw_ukhfd_weighted_regs_by_gp_practice
--December 17th Fix to add more titles and include FY years from 2022/23 to 2028/29
select
    gp_practice_code as practice_code,
    metric_name,
    metric_value::float as metric_value,
    effective_snapshot_date as financial_year_start,
    data_source_file_for_this_snapshot_version as source_file_version
from {{ ref('raw_ukhfd_weighted_regs_by_gp_practice') }}
where (title like 'gp_need_index%' OR title = 'GP practice weighted populations' OR title = 'weighted populations (inputs)')
  and gp_practice_code is not null
  and metric_value is not null
