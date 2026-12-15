select * from {{ ref('raw_myria_matched_eligible_patients') }}
where not source_file = 'MATCHED_ELIGIBLE_PATIENTS_20261113_1231_1TO1.csv' -- exclude file with duplicate patients (fails tests)
