"""Plan reuse from dbt's actual selection. No descendant exclusions."""

import hashlib
import json
import re
from functools import lru_cache


PREFIX = "model.wnl_analytics."
SLAM = {PREFIX + "stg_" + feed for feed in ("lsacm", "lsplcm", "lsdrplcm", "lsdeplcm")}
REGISTRY = "source.wnl_analytics.sdl_wnl.META_FILE_REGISTRY"
CLOCK = re.compile(
    r"\b(current_date|current_timestamp|current_time|localtimestamp|localtime|sysdate|"
    r"getdate|systimestamp|run_started_at|random|uuid_string|current_user|invocation_id|"
    r"env_var|modules\.datetime|current_role|current_session|seq[1248]|uniform)\b", re.I
)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def clock_dependent(key, code):
    # SLAM's append-only models use current_date() to reject future activity.
    # Their input signature includes the Snowflake date. EPD only logs the invocation ID.
    if key in SLAM:
        code = re.sub(r"\bcurrent_date\(\)", "", code, flags=re.I)
    if key == PREFIX + "stg_epd_pc_meds":
        code = code.replace('"invocation_id": invocation_id', "")
    return bool(CLOCK.search(code))


def material(node):
    return node["config"]["materialized"]


def candidates(nodes, selected):
    return {k for k in selected if k.startswith(PREFIX)
            and (material(nodes[k]) == "table"
                 or (material(nodes[k]) == "incremental" and (k in SLAM or k == PREFIX + "stg_epd_pc_meds")))
            and re.fullmatch(r"[a-zA-Z0-9_]+", nodes[k]["name"])}


def relations(manifest, selected):
    """Stop at stored parents outside this build. A view is never a data boundary."""
    nodes = manifest["nodes"]
    todo = list(candidates(nodes, selected))
    seen = set()
    result = {}
    while todo:
        key = todo.pop()
        if key in seen:
            continue
        seen.add(key)
        if key in manifest["sources"]:
            result[key] = manifest["sources"][key]["relation_name"]
        elif key in nodes:
            node = nodes[key]
            if material(node) != "ephemeral" and (material(node) != "view" or key not in selected):
                result[key] = node["relation_name"]
            if key in selected or material(node) in ("view", "ephemeral"):
                todo.extend(node["depends_on"]["nodes"])
    return result


def signatures(manifest, selected, versions, environment, day):
    """Propagate changed inputs through views and tables in dependency order."""
    nodes = manifest["nodes"]
    eligible = candidates(nodes, selected)
    tests = {}
    for key in sorted(selected):
        if key.startswith("test."):
            test = nodes[key]
            for parent in test["depends_on"]["nodes"]:
                tests.setdefault(parent, []).append([key, test["raw_code"], test["config"]])
    # Include all macro bodies, even where Fusion does not expose the full
    # dispatch chain. An unrelated model edit need not reset every baseline.
    environment = digest([environment, manifest["metadata"]["dbt_version"],
                          {k: v["macro_sql"] for k, v in manifest["macros"].items()}])

    @lru_cache(None)
    def version(key):
        if key in manifest["sources"]:
            return versions.get(key)
        node = nodes.get(key)
        if not node:
            return None
        if key not in selected and material(node) not in ("view", "ephemeral"):
            return versions.get(key)
        if key in selected and material(node) == "seed":
            checksum = node.get("checksum", {})
            if checksum.get("name") == "sha256" and checksum.get("checksum"):
                return digest([key, checksum, node["config"]])
            return None
        if key not in eligible and material(node) not in ("view", "ephemeral"):
            return None  # Snapshots and unreviewed incremental behaviour.
        parents = node["depends_on"]["nodes"]
        if not parents or clock_dependent(key, node["raw_code"]):
            return None
        # A file registry refresh alone cannot change existing SLAM rows.
        # Only the four append-by-file-and-batch models have this property.
        inputs = {p: version(p) for p in parents if not (key in SLAM and p == REGISTRY)}
        if not inputs or not all(inputs.values()):
            return None
        if key not in selected and material(node) == "view":
            if not versions.get(key):
                return None
            inputs["view"] = versions[key]
        return digest([environment, key, node["raw_code"], node["config"], node.get("relation_name"),
                       node.get("description"), node.get("columns"),
                       inputs, tests.get(key), day if key in SLAM else None])

    return {key: signature for key in eligible if (signature := version(key))}


def checked_parents(nodes, test):
    # A raw input already covered by a table's signature is unchanged too.
    # In particular, EPD compares each staged month with both raw deliveries.
    parents = set(nodes[test]["depends_on"]["nodes"])
    covered = {p for k in parents if k in nodes for p in nodes[k]["depends_on"]["nodes"]
               if p.startswith(PREFIX + "raw_")}
    return parents - covered


def plan(manifest, selected, inputs, versions, prior):
    """Keep every test involving a model that is rebuilding, and its parents."""
    nodes = manifest["nodes"]
    reusable = {k for k, v in inputs.items() if versions.get(k)
                and prior.get(k) == digest([v, versions[k]])}
    tests = [checked_parents(nodes, k) for k in selected if k.startswith("test.")]

    # A missing or replaced intermediate table invalidates its consumers,
    # even when its original inputs still match.
    def retain_descendants(keep):
        seen = set(keep)
        todo = list(keep)
        while todo:
            for k in manifest["child_map"].get(todo.pop(), []):
                if k in selected and k not in seen:
                    seen.add(k)
                    todo.append(k)
        reusable.difference_update(seen)

    tested = {k for t in selected if t.startswith("unit_test.")
              for k in manifest["unit_tests"][t]["depends_on"]["nodes"]}
    retain_descendants((inputs.keys() - reusable) | tested)
    # Excluding a model in Fusion also removes every test reading it. If one
    # side of a comparison is changing, keep both. Repeat through shared tests.
    while True:
        keep = set()
        for parents in tests:
            if parents & reusable and parents - reusable:
                keep.update(parents & reusable)
        if not keep:
            break
        retain_descendants(keep)
    return reusable


def baseline(manifest, selected, results, before, after, versions, final, skipped, mismatches=()):
    """Only successful, stable builds can establish evidence for another run."""
    nodes = manifest["nodes"]
    invalid = set(mismatches)
    built = {r["unique_id"]: r for r in results}
    for key in selected:
        if key not in nodes:
            continue
        node = nodes[key]
        r = built.get(key, {})
        if key.startswith("test."):
            parents = checked_parents(nodes, key)
            if not parents <= skipped and (
                r.get("status") != "pass" or clock_dependent(key, r.get("compiled_code") or "")
            ):
                invalid.update(parents)
        elif key.startswith("seed.") and r.get("status") != "success":
            invalid.add(key)
        elif key.startswith("model.") and key not in skipped and material(node) != "ephemeral":
            code = r.get("compiled_code")
            if (r.get("status") != "success" or not code or clock_dependent(key, code)
                    or node["relation_name"] != r.get("relation_name")):
                invalid.add(key)
    # A compiled macro can contain clock logic invisible in the calling SQL.
    todo = list(invalid)
    while todo:
        for child in manifest["child_map"].get(todo.pop(), []):
            if child in selected and child not in invalid:
                invalid.add(child)
                todo.append(child)
    saved = {}
    for key, signature in before.items():
        if (key in invalid or not final.get(key) or after.get(key) != signature
                or key in skipped and final[key] != versions[key]):
            continue
        saved[key] = digest([signature, final[key]])
    return saved
