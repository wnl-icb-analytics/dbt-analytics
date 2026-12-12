"""Check the scheduled selection against the last successful run of this job."""

import json
import os
from pathlib import Path
import subprocess
import sys

from selection_metadata import LOAD_FEEDS, SDL, metadata
from selection_plan import baseline, digest, plan, relations, signatures


ARTIFACT = "sdl-csds-versions"


def previous(tmp, job):
    """Never look past a failed, skipped, forced or rerun job."""
    runs = json.loads(subprocess.check_output([
        "gh", "run", "list", "--workflow", "dbt-scheduled.yml", "--branch", "main",
        "--event", "workflow_dispatch", "--limit", "40",
        "--json", "databaseId,displayTitle,attempt,conclusion",
    ]))
    # The 09:00 job can reuse the 06:00 build. CSDS compares daily runs only.
    titles = {"dbt daily"}
    if job == "sdl-intraday":
        titles.add("dbt sdl-intraday")
    prior = (r for r in runs if r["displayTitle"] in titles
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


def list_nodes(args):
    out = subprocess.check_output([
        "dbt", "ls", "--target", "prod", "--profiles-dir", ".",
        "--vars", "{disable_dbt_artifacts_autoupload: true}",
        "--quiet", "--output", "json", "--output-keys", "unique_id", *args,
    ], text=True)
    return {json.loads(line)["unique_id"] for line in out.splitlines() if line.strip()}


def reduced_selector(args, nodes, selected, proposed):
    """A CLI exclusion drops tests even when the other side is changing.

    In a YAML selector Fusion can exclude just the models and their own
    tests. Keep the original cautious boundary for tests outside the daily job.
    """
    if args[0] != "--select":
        raise ValueError("Expected scheduled build selectors")
    include = args[1:]
    exclude = []
    options = []
    if "--indirect-selection" in args:
        boundary = args.index("--indirect-selection")
        include = args[1:boundary]
        options = args[boundary:boundary + 2]
        if args[boundary + 2] != "--exclude":
            raise ValueError("Expected daily exclusions")
        exclude.extend(args[boundary + 3:])
        exclude.extend({"method": "fqn", "value": node["name"]}
                       for key, node in nodes.items() if key.startswith("test.") and key not in selected
                       and selected.intersection(node["depends_on"]["nodes"]))
    exclude.extend({"method": "fqn", "value": nodes[k]["name"], "indirect_selection": "empty"}
                   for k in sorted(proposed))
    name = "daily_reuse" if options else "sdl_intraday_reuse"
    definition = {"union": [*include, {"exclude": exclude}]}
    # This project has no selectors file. Refuse to overwrite one if that changes.
    selector = json.dumps({"selectors": [{"name": name, "definition": definition}]})
    with Path("selectors.yml").open("x") as file:
        file.write(selector)
    return ["--selector", name, *options]


def safe_difference(nodes, selected, reduced, proposed):
    removed = selected - reduced
    if not reduced or reduced - selected or not proposed <= removed:
        return False
    for key in removed - proposed:
        if not key.startswith("test."):
            return False
        parents = set(nodes[key]["depends_on"]["nodes"])
        if not parents or not parents <= proposed:
            return False
    return True


def comparison_versions(versions, report):
    # Undo only the loader's confirmed empty inserts for comparison. Save
    # the real post-load versions for checking stability and the next job.
    result = versions.copy()
    for feed in LOAD_FEEDS:
        key = SDL + feed
        if key in result:
            before = report.get(key)
            # An empty INSERT may move the commit time, but cannot explain a
            # replacement, a different row count or a registry correction.
            result[key] = before if before and before[1] == versions[key][1] else None
    return result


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
        prior = previous(tmp, job)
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
            compare = inputs
            if job == "sdl-intraday":
                report = tmp / "sdl-load.json"
                old = json.loads(report.read_text()) if report.exists() else {}
                compare = signatures(manifest, selected, comparison_versions(versions, old), env, day)
            skip = plan(manifest, selected, compare, versions, prior)
            if skip:
                reduced = reduced_selector(args, nodes, selected, skip)
                try:
                    verified = safe_difference(nodes, selected, list_nodes(reduced), skip)
                except Exception:
                    Path("selectors.yml").unlink()
                    raise
                if not verified:
                    Path("selectors.yml").unlink()
                    print("Unexpected selection difference. Keeping the full build.", file=summary)
                    skip = set()
            print(f"### Reusing {len(skip)} unchanged tables", file=summary)
            for key in sorted(skip):
                print(f"- {key}", file=summary)
            local.write_text(json.dumps({"selected": sorted(selected), "inputs": inputs,
                                         "versions": versions, "skip": sorted(skip)}))
            if skip:
                with open(os.environ["GITHUB_OUTPUT"], "a") as output:
                    print("args=build " + " ".join(reduced), file=output)
        else:
            state = baseline(manifest, selected, results, data["inputs"], inputs,
                             data["versions"], versions, set(data["skip"]))
            print(f"Saved {len(state)} verified table versions.", file=summary)
            (tmp / "selection.json").write_text(json.dumps(state))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Connector errors may contain SQL. Never print them in a public workflow.
        sys.exit(f"Build selection unavailable ({type(exc).__name__}).")
