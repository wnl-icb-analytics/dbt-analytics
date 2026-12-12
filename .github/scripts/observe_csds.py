"""Compare CSDS staging inputs around a normal daily build. Never select or skip nodes.

Take the whole feed as one unit. A correction to any month, including a change
to ActiveSubmission or the header, invalidates the comparison for every table.
Compare physical change tokens, view definitions and compiled dbt code with the
last daily build. A weekly build or a deploy that replaced a table also breaks
the comparison. Matching row counts cannot prove that values are unchanged.
"""

import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path


STAGING = "model.wnl_analytics.stg_csds_"
RAW = "model.wnl_analytics.raw_csds_"
CLOCK = re.compile(
    r"\b(current_date|current_timestamp|current_time|localtimestamp|sysdate|getdate|systimestamp)\b", re.I
)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def snapshot(cursor):
    """Read metadata only. The DATA_LAKE views are recreated each morning."""
    views = cursor.execute("show views in schema DATA_LAKE.CSDS").fetchall()
    definitions = {v["name"]: v["text"] for v in views}
    tokens = []
    for name, definition in sorted(definitions.items()):
        table = f'"Data_Store_CSDS"."CSDS"."{name}"'
        if (not re.fullmatch(r"[A-Za-z0-9_]+", name) or CLOCK.search(definition)
                or not re.search(r'(?i:\bfrom\s+)' + re.escape(table) + r'\s*;?\s*$', definition)):
            raise ValueError("Unexpected CSDS view mapping")
        # Snowflake requires literal arguments. Compare tokens for equality only.
        tokens.append(f"""system$last_change_commit_time('{table}') as t{len(tokens)}""")
    if not tokens or len(tokens) != len(views):
        raise ValueError("Missing or ambiguous CSDS views")
    changes = cursor.execute("select " + ", ".join(tokens)).fetchone()
    if len(changes) != len(tokens) or None in changes.values():
        raise ValueError("Missing source change token")
    targets = cursor.execute("show tables in schema STAGING.CSDS").fetchall()
    return {
        "sources": sorted(definitions),
        "inputs": digest([definitions, changes]),
        "tables": {
            t["name"]: {
                "version": digest([t["created_on"], t["row_timestamp"]]),
                "rows": digest(t["rows"]),
            }
            for t in targets if t["kind"] in ("TABLE", "TRANSIENT")
            and all(t[key] is not None for key in ("created_on", "row_timestamp", "rows"))
        },
    }


def lineage(manifest, results, sources):
    """Follow only successful CSDS builds up to their physical inputs."""
    nodes = manifest["nodes"]
    tables = {
        key: node["alias"].upper() for key, node in nodes.items()
        if key.startswith(STAGING)
        and node["config"]["materialized"] == "table"
    }
    if not tables or len(set(tables.values())) != len(tables):
        raise ValueError("Missing or ambiguous CSDS tables")
    built = {r["unique_id"]: r for r in results["results"] if r["status"] == "success"}
    sql = {}
    queue = list(tables)
    while queue:
        key = queue.pop()
        if key in sql:
            continue
        if key in manifest["sources"]:
            src = manifest["sources"][key]
            if src["name"] not in sources or src["relation_name"] != f'"DATA_LAKE"."CSDS"."{src["name"]}"':
                raise ValueError("Unmapped source")
            sql[key] = src["relation_name"]
            continue
        node = nodes[key]
        result = built[key]
        code = result["compiled_code"]
        if (not key.startswith((STAGING, RAW))
                or node["database"] != "STAGING"
                or node["schema"] != ("CSDS" if key.startswith(STAGING) else "DBT_RAW")
                or node["relation_name"] != result["relation_name"]
                or not node["depends_on"]["nodes"] or not code or CLOCK.search(code)):
            raise ValueError("Unverified dependency or time-dependent SQL")
        sql[key] = [code, node["config"], node["relation_name"]]
        queue.extend(node["depends_on"]["nodes"])
    return sorted(tables.values()), digest(sql)


def compare(before, after, previous, names, code):
    """Only publish a baseline if the inputs were stable throughout the build."""
    if before["inputs"] != after["inputs"]:
        return None, "Sources changed during the build."
    if not all(name in after["tables"] for name in names):
        return None, "Some targets are missing after the build."
    tables = {name: after["tables"][name] for name in names}
    old = {name: before["tables"].get(name) for name in names}
    if any(old[name] and old[name]["version"] == tables[name]["version"] for name in names):
        return None, "Could not verify that every target was rebuilt."
    state = {"inputs": after["inputs"], "code": code, "targets": digest(tables)}
    if not previous:
        return state, "No comparable preceding daily run."
    if previous["inputs"] != state["inputs"]:
        return state, "Source tokens or view definitions changed."
    if previous["code"] != code:
        return state, "Compiled SQL or configuration changed."
    if None in old.values() or digest(old) != previous["targets"]:
        return state, "A target changed or disappeared between daily runs."
    changed = sum(old[name]["rows"] != tables[name]["rows"] for name in names)
    if changed:
        return None, f"Unexpected row-count changes in {changed} tables despite matching inputs."
    return state, f"{len(names)} candidate tables. Their row counts matched after rebuilding."


def previous_state(tmp):
    """Never search past a failed, skipped or rerun daily build."""
    out = subprocess.check_output([
        "gh", "run", "list", "--workflow", "dbt-scheduled.yml", "--branch", "main",
        "--event", "workflow_dispatch", "--limit", "40",
        "--json", "databaseId,displayTitle,attempt,conclusion",
    ])
    prior = (r for r in json.loads(out) if r["displayTitle"] == "dbt daily"
             and r["databaseId"] < int(os.environ["GITHUB_RUN_ID"]))
    last = max(prior, key=lambda r: r["databaseId"], default=None)
    if not last or last["conclusion"] != "success" or last["attempt"] != 1:
        return None
    dest = tmp / "previous-csds"
    download = subprocess.run([
        "gh", "run", "download", str(last["databaseId"]), "--name", "csds-daily-v1",
        "--dir", str(dest),
    ], capture_output=True)
    return json.loads((dest / "csds-state.json").read_text()) if download.returncode == 0 else None


def main():
    import snowflake.connector
    from snowflake.connector import DictCursor

    tmp = Path(os.environ["RUNNER_TEMP"])
    with snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"],
        private_key_file_pwd=os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "").encode() or None,
        role="DBT_ADMIN", warehouse="WH_NCL_ENGINEERING_XS",
    ) as conn:
        sample = snapshot(conn.cursor(DictCursor))
    initial = tmp / "csds-before.json"
    if sys.argv[1] == "before":
        initial.write_text(json.dumps(sample))
        return
    names, code = lineage(
        json.loads(Path("target/manifest.json").read_text()),
        json.loads(Path("target/run_results.json").read_text()),
        sample["sources"],
    )
    state, message = compare(json.loads(initial.read_text()), sample, previous_state(tmp), names, code)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        print("### CSDS daily build observation", file=summary)
        print(message, "No selection changed. Equal counts do not establish equal data.", file=summary)
    if state:
        (tmp / "csds-state.json").write_text(json.dumps(state))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Avoid exposing connector diagnostics or SQL in this public workflow.
        sys.exit(f"CSDS observation unavailable ({type(exc).__name__}).")
