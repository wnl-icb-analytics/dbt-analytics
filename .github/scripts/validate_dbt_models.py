"""Build selected UEC code models with their encounter parent.

Reconciliation tests compare a model with separately built source or model
data. A partial build mixes fresh and stale relations, so they are excluded
here and run in scheduled and full builds, which rebuild both sides.
"""

import argparse
import json
import subprocess
import sys


UEC_CODES = {"int_sus_uec_diagnosis", "int_sus_uec_procedure"}
UEC_PARENT = "int_sus_uec_encounter"
EXCLUDE = ["--exclude", "tag:reconciliation"]


def build_selection(nodes, selectors):
    models = {node["name"] for node in nodes if node["resource_type"] == "model"}
    if models & UEC_CODES and UEC_PARENT not in models:
        # Keep the original tests and add the parent's own tests without testing siblings.
        names = {node["name"] for node in nodes}
        return sorted(names | {UEC_PARENT}), "cautious"

    # Fusion can spend minutes resolving thousands of individual names.
    return selectors, "eager"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=["dev", "prod"], default="dev")
    parser.add_argument("--state")
    parser.add_argument("--select", nargs="+", required=True)
    parser.add_argument("--full-refresh", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    common = ["--target", args.target, "--profiles-dir", "."]
    if args.state:
        common += ["--state", args.state]
    result = subprocess.run(
        ["dbt", "ls", *common, "--select", *args.select, *EXCLUDE,
         "--indirect-selection", "eager", "--output", "json",
         "--output-keys", "name", "resource_type", "--quiet"],
        capture_output=True, text=True,
    )
    if result.returncode:
        print(result.stdout, end="")
        print(result.stderr, end="", file=sys.stderr)
        raise SystemExit(result.returncode)
    # Fail on unexpected output rather than silently skipping validation.
    nodes = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    if not nodes:
        print(f"No nodes selected for {args.target} build.")
        return
    selection, mode = build_selection(nodes, args.select)
    print(
        f"dbt ls selected {len(nodes)} nodes for {args.target}. "
        f"Build selectors={len(selection)}, indirect selection={mode}.",
        flush=True,
    )
    command = ["dbt", "build", *common, "--select", *selection, *EXCLUDE,
               "--indirect-selection", mode]
    if args.state and args.target == "dev":
        command += ["--defer", "--favor-state"]
    if args.full_refresh:
        command.append("--full-refresh")
    if args.dry_run:
        print(json.dumps(command))
    else:
        subprocess.run(command, check=True)


if __name__ == "__main__":
    main()
