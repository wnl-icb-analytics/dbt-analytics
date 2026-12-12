"""Plan reuse from dbt's actual selection. No descendant exclusions."""

import hashlib
import json
import re
from functools import lru_cache


PREFIX = "model.wnl_analytics."
FEEDS = {"LSACM", "LSDEPLCM", "LSDRPLCM", "LSPLCM"}
SLAM = {PREFIX + "stg_" + feed.lower() for feed in FEEDS}
SDL = SLAM | {PREFIX + name for name in (
    "stg_slam_latest_submission", "stg_comopl", "stg_ref", "stg_ambulance_master_data",
    "stg_mh_apc", "stg_mh_nonapc", "stg_mh_referrals", "int_cost_index_slam_activity_monthly",
    "fct_person_cost_index_monthly", "int_person_cost_index_actual_monthly",
    "int_person_resource_index_exposure_monthly",
    "fct_cost_index_by_org_month", "int_cost_index_source_coverage",
)}
CSDS = {PREFIX + "int_csds_care_contact_context", PREFIX + "int_csds_coded_immunisation"}
EPD = PREFIX + "stg_epd_pc_meds"
EPD_INPUTS = {PREFIX + "raw_epd_pc_medsv1", PREFIX + "raw_epd_pc_medsv2"}
CLOCK = re.compile(
    r"\b(current_date|current_timestamp|current_time|localtimestamp|localtime|sysdate|"
    r"getdate|systimestamp|run_started_at|random|uuid_string|current_user|invocation_id|"
    r"env_var|modules\.datetime|current_role|current_session|seq[1248]|uniform)\b", re.I
)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def clock_dependent(key, code):
    # Only reuse SDL within the same Snowflake date. Some feeds reject future activity.
    if key in SDL and key.startswith(PREFIX + "stg_"):
        code = re.sub(r"\bcurrent_date\b", "", code, flags=re.I)
    if key == EPD:
        # The period comparison logs its invocation in a query comment.
        code = re.sub(r'/\*[^*]*"invocation_id": invocation_id,[^*]*\*/', "", code)
    return bool(CLOCK.search(code))


def material(node):
    return node["config"]["materialized"]


def candidates(nodes, selected):
    result = set()
    for k in selected:
        if not k.startswith(PREFIX):
            continue
        node = nodes[k]
        if k in SLAM:
            if material(node) == "incremental" and node["config"].get("incremental_strategy") == "append":
                result.add(k)
        elif k == EPD:
            # Any correction to either delivery must run the full period comparison.
            config = node["config"]
            if (material(node) == "incremental" and config.get("incremental_strategy") == "delete+insert"
                    and config.get("unique_key") == "processed_period"
                    and set(node["depends_on"]["nodes"]) == EPD_INPUTS):
                result.add(k)
        elif material(node) == "table" and (k in SDL or k in CSDS or k.startswith(PREFIX + "stg_csds_")):
            result.add(k)
    return result


def check_view(key, selected):
    # Both schedules read these views, but only the daily job rebuilds them.
    return key not in selected or key in {
        PREFIX + "stg_dictionary_dbo_organisation", PREFIX + "raw_dictionary_dbo_organisation",
    }


def relations(manifest, selected):
    """Stop at stored parents outside this build. A view is never a data boundary."""
    nodes = manifest["nodes"]
    eligible = candidates(nodes, selected)
    todo = list(eligible)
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
            if key in selected and key not in eligible and material(node) not in ("view", "ephemeral"):
                continue
            if material(node) != "ephemeral" and (material(node) != "view" or check_view(key, selected)):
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
                if parent in eligible:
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
        if key not in eligible and material(node) not in ("view", "ephemeral"):
            return None  # Snapshots and unreviewed incremental behaviour.
        parents = node["depends_on"]["nodes"]
        if not parents or clock_dependent(key, node["raw_code"]):
            return None
        inputs = {p: version(p) for p in parents}
        if not inputs or not all(inputs.values()):
            return None
        if material(node) == "view" and check_view(key, selected):
            if not versions.get(key):
                return None
            inputs["view"] = versions[key]
        return digest([environment, key, node["raw_code"], node["config"], node.get("relation_name"),
                       node.get("description"), node.get("columns"),
                       inputs, tests.get(key), day if key in SDL else None])

    return {key: signature for key in eligible if (signature := version(key))}


def plan(manifest, selected, inputs, versions, prior):
    """A changed output invalidates its consumers even if the inputs match."""
    reusable = {k for k, v in inputs.items() if versions.get(k)
                and prior.get(k) == digest([v, versions[k]])}
    tested = {k for t in selected if t.startswith("unit_test.")
              for k in manifest["unit_tests"][t]["depends_on"]["nodes"]}
    return reusable - descendants(manifest, (inputs.keys() - reusable) | tested)


def descendants(manifest, roots):
    seen = set(roots)
    todo = list(roots)
    while todo:
        for k in manifest["child_map"].get(todo.pop(), []):
            if k not in seen:
                seen.add(k)
                todo.append(k)
    return seen


def baseline(manifest, selected, results, before, after, versions, final, skipped):
    """Only successful, stable builds can establish evidence for another run."""
    nodes = manifest["nodes"]
    invalid = set()
    built = {r["unique_id"]: r for r in results}
    for key in selected:
        if key not in nodes:
            continue
        node = nodes[key]
        r = built.get(key, {})
        if key.startswith("test."):
            parents = set(node["depends_on"]["nodes"])
            # WARN tests must still run against reused tables. A warning
            # from an error-severity test cannot establish a baseline.
            advisory = node["config"].get("severity", "").lower() == "warn"
            if parents <= skipped and not advisory and not r:
                continue
            ok = r.get("status") == "pass" or (advisory and r.get("status") == "warn")
            if not ok or not r.get("compiled_code") or clock_dependent(key, r["compiled_code"]):
                invalid.update(parents)
        elif key.startswith("seed.") and r.get("status") != "success":
            invalid.add(key)
        elif key.startswith("model.") and key not in skipped and material(node) != "ephemeral":
            code = r.get("compiled_code")
            if (r.get("status") != "success" or not code or clock_dependent(key, code)
                    or node["relation_name"] != r.get("relation_name")):
                invalid.add(key)
    for key, signature in before.items():
        if (not final.get(key) or after.get(key) != signature
                or key in skipped and final[key] != versions[key]):
            invalid.add(key)
    invalid = descendants(manifest, invalid)
    return {k: digest([v, final[k]]) for k, v in before.items() if k not in invalid}
