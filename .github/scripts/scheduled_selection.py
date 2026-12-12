"""Check the scheduled selection against the last successful run of this job."""

import json
import os
from collections import Counter
from pathlib import Path
import subprocess
import sys

from selection_metadata import SLAM_SOURCES, metadata
from selection_plan import baseline, candidates, checked_parents, digest, plan, relations, signatures


ARTIFACT = "dbt-selection-v2"


def previous(tmp, job):
    """Never look past a failed, skipped, forced or rerun job."""
    runs = json.loads(subprocess.check_output([
        "gh", "run", "list", "--workflow", "dbt-scheduled.yml", "--branch", "main",
        "--event", "workflow_dispatch", "--limit", "40",
        "--json", "databaseId,displayTitle,attempt,conclusion",
    ]))
    prior = (r for r in runs if r["displayTitle"] == f"dbt {job}"
             and r["databaseId"] < int(os.environ["GITHUB_RUN_ID"]))
    last = max(prior, key=lambda r: r["databaseId"], default=None)
    if not last or last["conclusion"] != "success" or last["attempt"] != 1:
        return {}
    dest = tmp / "previous-selection"
    download = subprocess.run([
        "gh", "run", "download", str(last["databaseId"]), "--name", ARTIFACT,
        "--dir", str(dest),
    ], capture_output=True)
    return json.loads((dest / "selection.json").read_text()) if download.returncode == 0 else {}


def list_nodes(args, exclude=()):
    if exclude:
        if "--exclude" not in args:
            args = [*args, "--exclude"]
        args = [*args, *sorted(k.split(".")[-1] for k in exclude)]
    out = subprocess.check_output([
        "dbt", "ls", "--target", "prod", "--profiles-dir", ".",
        "--vars", "{disable_dbt_artifacts_autoupload: true}",
        "--quiet", "--output", "json", "--output-keys", "unique_id", *args,
    ], text=True)
    return {json.loads(line)["unique_id"] for line in out.splitlines() if line.strip()}


def safe_difference(nodes, selected, reduced, proposed):
    if not reduced or reduced - selected or not proposed <= selected - reduced:
        return False
    for key in selected - reduced - proposed:
        if not key.startswith("test."):
            return False
        parents = checked_parents(nodes, key)
        if not parents or not parents <= proposed:
            return False
    return True


def main():
    import snowflake.connector

    tmp = Path(os.environ["RUNNER_TEMP"])
    job = os.environ["SELECTION_JOB"]
    initial = sys.argv[1] == "before"
    local = tmp / "selection-before.json"
    if initial:
        command, *args = os.environ["DBT_ARGS"].split()
        if command != "build" or job not in ("daily", "sdl-intraday"):
            raise ValueError("Unexpected job")
        selected = list_nodes(args)
        last = previous(tmp, job)
        prior = last.get("versions", {})
    else:
        data = json.loads(local.read_text())
        selected = set(data["selected"])
        results = json.loads(Path("target/run_results.json").read_text())["results"]
    manifest = json.loads(Path("target/manifest.json").read_text())
    nodes = manifest["nodes"]
    # Global config and macro changes invalidate the graph. Model and test
    # changes invalidate just the affected paths, not every unrelated merge.
    env = digest([Path(p).read_text() for p in ("dbt_project.yml", "package-lock.yml", "profiles.yml",
                                               __file__, ".github/scripts/selection_plan.py",
                                               ".github/scripts/selection_metadata.py")])
    objects = relations(manifest, selected)
    with snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"],
        private_key_file_pwd=os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "").encode() or None,
        role="DBT_ADMIN", warehouse="WH_NCL_ENGINEERING_XS",
    ) as conn:
        cur = conn.cursor()
        day = str(cur.execute("select current_date()").fetchone()[0])
        versions = metadata(cur, objects)
    inputs = signatures(manifest, selected, versions, env, day)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        if initial:
            # Compare SLAM sources before the loader's empty inserts. Check
            # stability during dbt against the actual post-load tokens below.
            report = tmp / "slam-load.json"
            compare = inputs
            if job == "sdl-intraday":
                # A missing or ambiguous report must retain every SLAM path.
                feeds = {"source.wnl_analytics.sdl_wnl." + n.split(".")[-1] for n in SLAM_SOURCES}
                old = json.loads(report.read_text()) if report.exists() else {}
                if old.keys() != feeds or not feeds <= versions.keys():
                    old = dict.fromkeys(feeds)
                compare = signatures(manifest, selected, {**versions, **old}, env, day)
            proposed = plan(manifest, selected, compare, versions, prior)
            permitted = job in os.environ.get("REUSE_TABLES", "").split(",")
            skip = set()
            if proposed:
                reduced = list_nodes(args, proposed)
                if not safe_difference(nodes, selected, reduced, proposed):
                    print("Unexpected selector difference. Keeping the full build.", file=summary)
                elif permitted:
                    skip = proposed
            print("### Scheduled selection", file=summary)
            print(f"{len(candidates(nodes, selected))} stored models considered, "
                  f"{len(proposed)} candidates, {len(skip)} reused.", file=summary)
            layers = Counter(nodes[k]["original_file_path"].split("/")[1] for k in proposed)
            for layer, count in sorted(layers.items()):
                print(f"- {layer} ({count})", file=summary)
            local.write_text(json.dumps({"selected": sorted(selected), "inputs": inputs,
                                         "versions": versions, "skip": sorted(skip),
                                         "proposed": sorted(proposed), "rows": last.get("rows", {})}))
            with open(os.environ["GITHUB_OUTPUT"], "a") as output:
                print("exclude=" + " ".join(sorted(nodes[k]["name"] for k in skip)), file=output)
        else:
            # Compare reported CTAS counts during observation. A match is
            # supporting evidence only. A difference invalidates the path.
            rows = {}
            for r in results:
                key = r["unique_id"]
                count = (r.get("adapter_response") or {}).get("rows_affected")
                if (key in inputs and nodes[key]["config"]["materialized"] == "table"
                        and isinstance(count, int) and count >= 0):
                    rows[key] = digest(count)
            proposed = set(data["proposed"])
            observed = [r for r in results if r["unique_id"] in proposed]
            seconds = sum(r.get("execution_time") or 0 for r in observed)
            print(f"{len(observed)} candidates rebuilt in {seconds:.0f} summed model seconds.", file=summary)
            checked = rows.keys() & data["rows"].keys() & proposed
            changed = {k for k in checked if rows[k] != data["rows"][k]}
            state = baseline(manifest, selected, results, data["inputs"], inputs,
                             data["versions"], versions, set(data["skip"]), changed)
            print(f"Compared {len(checked)} rebuilt output counts. {len(changed)} changed. "
                  f"Saved {len(state)} verified table versions.", file=summary)
            saved = {"versions": state, "rows": {k: v for k, v in rows.items() if k in state}}
            (tmp / "selection.json").write_text(json.dumps(saved))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Connector errors may contain SQL. Never print them in a public workflow.
        sys.exit(f"Build selection unavailable ({type(exc).__name__}).")
