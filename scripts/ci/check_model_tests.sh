#!/usr/bin/env bash
# Require a test unless the primary key checker covers the model.
# Uses yq for YAML parsing.
# Only checks files passed as arguments (typically changed files in a PR).
# Tests can be defined at the model level or column level.

set -euo pipefail

if [[ $# -eq 0 ]]; then
    echo "PASSED: No files to check."
    exit 0
fi

# Check if yq is available
if ! command -v yq &> /dev/null; then
    echo "Error: yq is required but not installed."
    exit 1
fi

model_has_tests_or_key() {
    local model_name="$1"
    local model_dir="$2"

    # Try the model's own YAML before searching shared files in either directory.
    local yaml_files=("$model_dir/$model_name.yml" "$model_dir/$model_name.yaml")
    while IFS= read -r -d '' f; do
        yaml_files+=("$f")
    done < <(find "$model_dir" -maxdepth 1 -name "*.yml" -o -name "*.yaml" 2>/dev/null | tr '\n' '\0')

    local parent_dir
    parent_dir=$(dirname "$model_dir")
    if [[ -d "$parent_dir" ]]; then
        while IFS= read -r -d '' f; do
            yaml_files+=("$f")
        done < <(find "$parent_dir" -maxdepth 1 -name "*.yml" -o -name "*.yaml" 2>/dev/null | tr '\n' '\0')
    fi

    for yaml_file in "${yaml_files[@]}"; do
        [[ ! -f "$yaml_file" ]] && continue

        # Declared Primary Keys rejects invalid keys and warns about missing grain tests.
        model_tests=$(yq -r ".models[] | select(.name == \"$model_name\") | (.config.meta.primary_key // .tests // .data_tests) | length" "$yaml_file" 2>/dev/null || echo "0")
        if [[ "$model_tests" != "0" && "$model_tests" != "null" && -n "$model_tests" ]]; then
            return 0
        fi

        # Check for column-level tests
        col_tests=$(yq -r ".models[] | select(.name == \"$model_name\") | .columns[]? | (.tests // .data_tests) | length" "$yaml_file" 2>/dev/null || echo "")
        for count in $col_tests; do
            if [[ "$count" != "0" && "$count" != "null" && -n "$count" ]]; then
                return 0
            fi
        done
    done

    return 1
}

missing=()

for file in "$@"; do
    [[ "$file" != *.sql ]] && continue
    [[ ! -f "$file" ]] && continue
    [[ "$file" == *dbt_packages* ]] && continue
    [[ "$file" != models/* ]] && continue

    # Skip raw/ layer - tests not required
    [[ "$file" == */raw/* ]] && continue

    # Skip semantic/ layer - Snowflake semantic views are not queryable via
    # standard SELECT and the dbt_semantic_view package itself defines no tests
    [[ "$file" == models/semantic/* ]] && continue

    model_name=$(basename "$file" .sql)
    model_dir=$(dirname "$file")

    if ! model_has_tests_or_key "$model_name" "$model_dir"; then
        missing+=("$file")
    fi
done

if [[ ${#missing[@]} -gt 0 ]]; then
    echo "FAILED: Models missing tests:"
    echo ""
    for file in "${missing[@]}"; do
        echo "  - $file"
    done
    echo ""
    echo "Add at least one test for each model in a corresponding .yml file."
    echo "See: https://docs.getdbt.com/docs/build/data-tests"
    exit 1
fi

echo "PASSED: Checked models have tests or a declared primary key."
exit 0
