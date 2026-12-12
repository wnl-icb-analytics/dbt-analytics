import json
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from scheduled_selection import comparison_versions, previous, reduced_selector, safe_difference
from selection_metadata import FEEDS, SDL, metadata, normalise, refresh_sdl, summarise_load, tokens
from selection_plan import EPD, EPD_INPUTS, PREFIX, baseline, digest, plan, relations, signatures

SOURCE = "source.wnl_analytics.feed.example"
RAW = PREFIX + "raw_example"
TABLE = PREFIX + "stg_csds_care_contact"
FACT = PREFIX + "int_csds_care_contact_context"
OTHER = PREFIX + "stg_csds_mpi"
TEST = "test.wnl_analytics.compare"


def node(material, *parents):
    return {"name": "example", "relation_name": "STAGING.EXAMPLE.A", "raw_code": "select 1",
            "depends_on": {"nodes": list(parents)}, "config": {"materialized": material}}


class PlanTests(unittest.TestCase):
    def setUp(self):
        self.nodes = {RAW: node("view", SOURCE), TABLE: node("table", RAW),
                      FACT: node("table", TABLE), OTHER: node("table", SOURCE)}
        self.graph = {
            "nodes": self.nodes, "sources": {SOURCE: {"relation_name": "DATA_LAKE.FEED.A"}},
            "child_map": {RAW: [TABLE], TABLE: [FACT]}, "metadata": {"dbt_version": "2"},
            "macros": {}, "unit_tests": {},
        }
        self.selected = set(self.nodes)
        self.versions = {SOURCE: "source", TABLE: "staging", FACT: "fact", OTHER: "other"}

    def inputs(self):
        return signatures(self.graph, self.selected, self.versions, "env", "2026-01-01")

    def state(self):
        return {k: digest([v, self.versions[k]]) for k, v in self.inputs().items()}

    def reused(self, prior):
        return plan(self.graph, self.selected, self.inputs(), self.versions, prior)

    def test_first_run_and_unchanged_chain(self):
        self.assertFalse(self.reused({}))
        self.assertEqual(self.reused(self.state()), {TABLE, FACT, OTHER})

    def test_correction_without_row_count_change_and_missing_metadata(self):
        prior = self.state()
        self.versions[SOURCE] = "correction"
        self.assertFalse(self.reused(prior))
        del self.versions[SOURCE]
        self.assertFalse(self.reused(prior))

    def test_changed_parent_or_missing_target_invalidates_dependants_only(self):
        prior = self.state()
        self.versions[TABLE] = "replaced"
        self.assertEqual(self.reused(prior), {OTHER})
        del self.versions[TABLE]
        self.assertEqual(self.reused(prior), {OTHER})

    def test_changed_view_sql_config_and_macro(self):
        prior = self.state()
        self.nodes[RAW]["raw_code"] = "select 2"
        self.assertEqual(self.reused(prior), {OTHER})
        prior = self.state()
        self.nodes[FACT]["config"]["tags"] = ["new"]
        self.assertEqual(self.reused(prior), {TABLE, OTHER})
        self.graph["macros"]["macro.example"] = {"macro_sql": "select 3"}
        self.assertFalse(self.reused(prior))

    def test_current_date_propagates_downstream_only(self):
        self.nodes[FACT]["raw_code"] = "select current_date"
        self.assertEqual(self.reused(self.state()), {TABLE, OTHER})
        self.nodes[RAW]["raw_code"] = "select current_timestamp()"
        self.assertEqual(self.reused(self.state()), {OTHER})

    def test_unrelated_tables_and_non_append_slam_are_never_reused(self):
        for key, kind in [(PREFIX + "fct_csds_care_contact", "table"),
                          (PREFIX + "stg_lsplcm", "incremental"),
                          (PREFIX + "random", "table")]:
            self.nodes[key] = node(kind, SOURCE)
            self.selected.add(key)
            self.assertNotIn(key, self.inputs())

    def test_date_dependent_slam(self):
        slam = PREFIX + "stg_lsplcm"
        self.nodes[slam] = node("incremental", SOURCE)
        self.nodes[slam]["raw_code"] = "select current_date()"
        self.nodes[slam]["config"]["incremental_strategy"] = "append"
        self.selected.add(slam)
        tomorrow = signatures(self.graph, self.selected, self.versions, "env", "2026-01-02")
        self.assertIn(slam, self.inputs())
        self.assertNotEqual(self.inputs()[slam], tomorrow[slam])

    def test_epd_requires_both_deliveries_and_the_same_period_replacement(self):
        sources = []
        for delivery in ("MedsV1", "MedsV2"):
            raw = PREFIX + "raw_epd_pc_" + delivery.lower()
            source = "source.wnl_analytics.epd_primary_care." + delivery
            sources.append(source)
            self.graph["sources"][source] = {"relation_name": f'DATA_LAKE.EPD_PRIMARY_CARE."{delivery}"'}
            self.nodes[raw] = node("view", source)
            self.versions[source] = "initial"
        self.nodes[EPD] = node("incremental", *sorted(EPD_INPUTS))
        epd = self.nodes[EPD]
        epd["config"].update(incremental_strategy="delete+insert", unique_key="processed_period")
        epd["raw_code"] = '/* "invocation_id": invocation_id, */ select 1'
        self.selected.update({EPD, *EPD_INPUTS})
        self.versions[EPD] = "staged"
        prior = self.state()
        self.assertIn(EPD, self.reused(prior))
        for key in [*sources, EPD]:
            old = self.versions.pop(key)
            self.assertNotIn(EPD, self.reused(prior))
            self.versions[key] = "correction"
            self.assertNotIn(EPD, self.reused(prior))
            self.versions[key] = old
        epd["raw_code"] = "select invocation_id"
        self.assertNotIn(EPD, self.inputs())
        epd["raw_code"] = "select 1"
        epd["config"]["incremental_strategy"] = "append"
        self.assertNotIn(EPD, self.inputs())
        epd["config"]["incremental_strategy"] = "delete+insert"
        epd["depends_on"]["nodes"].pop()
        self.assertNotIn(EPD, self.inputs())

    def test_reused_target_modified_mid_build_has_no_baseline(self):
        final = dict(self.versions, **{TABLE: "replaced"})
        saved = baseline(self.graph, self.selected, [], self.inputs(), self.inputs(),
                         self.versions, final, {TABLE, FACT, OTHER})
        self.assertEqual(set(saved), {OTHER})

    def test_unselected_stored_parent_is_an_input_but_views_are_traversed(self):
        self.selected = {FACT}
        self.assertEqual(set(relations(self.graph, self.selected)), {TABLE, FACT})
        self.selected = {TABLE}
        self.assertEqual(set(relations(self.graph, self.selected)), {SOURCE, RAW, TABLE})

    def test_snapshot_incremental_and_seed_remain_in_build(self):
        for kind in ["snapshot", "incremental", "seed"]:
            self.nodes[TABLE]["config"]["materialized"] = kind
            self.assertEqual(self.reused(self.state()), {OTHER})

    def test_mixed_test_must_be_retained_if_either_side_changes(self):
        self.nodes[TEST] = node("test", TABLE, OTHER)
        self.selected.add(TEST)
        prior = self.state()
        self.versions[OTHER] = "changed"
        self.assertEqual(self.reused(prior), {TABLE, FACT})
        self.assertTrue(safe_difference(self.nodes, self.selected, {OTHER, RAW, TEST}, {TABLE, FACT}))
        self.assertFalse(safe_difference(self.nodes, self.selected, {OTHER, RAW}, {TABLE, FACT}))
        self.assertTrue(safe_difference(self.nodes, self.selected, {RAW}, {TABLE, FACT, OTHER}))

    def test_selector_preserves_the_original_daily_exclusions(self):
        args = ["--select", "+tag:daily", "--indirect-selection", "cautious",
                "--exclude", "tag:monthly-full"]
        self.nodes[TEST] = node("test", TABLE, OTHER)
        self.nodes[TEST]["name"] = "weekly_only"
        with TemporaryDirectory() as tmp, patch("scheduled_selection.Path", return_value=Path(tmp) / "plan"):
            options = reduced_selector(args, self.nodes, self.selected, {TABLE})
            self.assertEqual(options, ["--selector", "daily_reuse", "--indirect-selection", "cautious"])
            spec = json.loads((Path(tmp) / "plan").read_text())["selectors"][0]
            excludes = spec["definition"]["union"][-1]["exclude"]
            self.assertIn("tag:monthly-full", excludes)
            self.assertIn({"method": "fqn", "value": "weekly_only"}, excludes)
            with self.assertRaises(FileExistsError):
                reduced_selector(args, self.nodes, self.selected, {TABLE})

    def test_unexpected_model_or_unit_test_difference_blocks_plan(self):
        self.assertFalse(safe_difference(self.nodes, self.selected, {OTHER, RAW}, {TABLE}))
        self.assertFalse(safe_difference(self.nodes, self.selected, self.selected | {"extra"}, {TABLE}))
        self.graph["unit_tests"]["unit_test.example"] = node("unit_test", TABLE)
        self.selected.add("unit_test.example")
        self.assertEqual(self.reused(self.state()), {OTHER})

    def test_advisory_warning_requires_the_test_to_run_again(self):
        self.nodes[TEST] = node("test", TABLE)
        self.nodes[TEST]["config"]["severity"] = "WARN"
        self.selected.add(TEST)
        result = {"unique_id": TEST, "status": "warn", "compiled_code": "select 1"}
        skipped = {TABLE, FACT, OTHER}

        def saved(results):
            raw = {"unique_id": RAW, "status": "success", "compiled_code": "select 1",
                   "relation_name": self.nodes[RAW]["relation_name"]}
            return baseline(self.graph, self.selected, [raw, *results], self.inputs(), self.inputs(),
                            self.versions, self.versions, skipped)

        self.assertEqual(saved([result]), self.state())
        self.assertFalse(safe_difference(self.nodes, self.selected, {RAW}, skipped))
        self.assertTrue(safe_difference(self.nodes, self.selected, {RAW, TEST}, skipped))
        self.assertEqual(set(saved([])), {OTHER})
        for change in ({"status": "error"}, {"compiled_code": ""}, {"compiled_code": "select sysdate()"}):
            self.assertEqual(set(saved([dict(result, **change)])), {OTHER})
        self.nodes[TEST]["config"]["severity"] = "ERROR"
        self.assertEqual(set(saved([result])), {OTHER})

    def test_compiled_clock_failure_or_mid_build_change_cannot_seed_reuse(self):
        results = [{"unique_id": k, "status": "success", "compiled_code": "select 1",
                    "relation_name": n["relation_name"]} for k, n in self.nodes.items()]
        def saved(after):
            return baseline(self.graph, self.selected, results, self.inputs(), after,
                            self.versions, self.versions, set())
        self.assertEqual(saved(self.inputs()), self.state())
        self.assertFalse(saved({}))
        results[0]["compiled_code"] = "select sysdate()"
        self.assertEqual(set(saved(self.inputs())), {OTHER})
        results[0].update(status="error", compiled_code="select 1")
        self.assertEqual(set(saved(self.inputs())), {OTHER})


class MetadataTests(unittest.TestCase):
    def test_quoted_case_and_invalid_identifiers(self):
        self.assertEqual(normalise('db."Mixed".table'), '"DB"."Mixed"."TABLE"')
        self.assertIsNone(normalise("db.schema.a'"))
        self.assertIsNone(normalise("a.b"))

    def test_failed_batch_and_null_are_not_reusable(self):
        cursor = Mock()
        cursor.execute.return_value.fetchone.return_value = (None,)
        self.assertEqual(tokens(cursor, ["A.B.C"]), {})
        cursor.execute.side_effect = ValueError()
        self.assertEqual(tokens(cursor, ["A.B.C"]), {})

    @patch("selection_metadata.tokens")
    def test_recreated_source_views_need_unchanged_sql_and_commits(self, read):
        for schema, name in [("CSDS", "Example"), ("EPD_PRIMARY_CARE", "MedsV1"), ("EPD_PRIMARY_CARE", "MedsV2")]:
            key = f"source.wnl_analytics.{schema.lower()}.{name}"
            relation = {key: f'DATA_LAKE.{schema}."{name}"'}
            read.return_value = {f'"DATA_LAKE"."{schema}"."{name}"': "123"}
            cursor = Mock()
            cursor.fetchall.side_effect = [[(schema, name, sql)] for sql in
                                           ("select 1", "select 1", "select 2", "select current_date", None)] + [[]]
            initial = metadata(cursor, relation)
            self.assertIn(key, initial)
            self.assertEqual(initial, metadata(cursor, relation))
            self.assertNotEqual(initial, metadata(cursor, relation))
            for _ in range(3):
                self.assertFalse(metadata(cursor, relation))

    @patch("builtins.print")
    def test_eligibility_is_per_feed_and_requires_a_verified_zero(self, _):
        refresh = {"results": [dict(feed=k, run_id=1) for k in FEEDS]}
        rows = [dict(feed=k, status="incremental", inserted=0) for k in sorted(FEEDS)]
        self.assertEqual(summarise_load(refresh, {"results": rows}), FEEDS)
        for problem in [dict(inserted=2), dict(inserted=None), dict(status="rebuilt"),
                        dict(status="error"), dict(inserted=False)]:
            changed = [dict(rows[0], **problem), *rows[1:]]
            self.assertEqual(summarise_load(refresh, {"results": changed}), FEEDS - {"LSACM"})
        for bad in [rows[1:], [*rows, rows[0]]]:
            self.assertNotIn("LSACM", summarise_load(refresh, {"results": bad}))

    @patch("builtins.print")
    def test_summary_omits_raw_payloads(self, log):
        refresh = {"results": [{"feed": "LSACM", "run_id": 1}, {"feed": "MH", "error": "private"}]}
        report = {"results": [
            {"feed": "LSACM", "status": "incremental", "inserted": 42, "file": "private"},
            {"feed": "MH", "status": "error", "error": "private"},
            {"feed": "REF", "status": "rebuilt"},
            {"feed": "AMB", "status": "private"},
            {"feed": "private", "status": "incremental", "inserted": 0},
        ]}
        self.assertFalse(summarise_load(refresh, report))
        log.assert_any_call("LSACM refresh=ok load=incremental inserted=42")
        log.assert_any_call("MH refresh=error load=error")
        log.assert_any_call("REF refresh=unverified load=rebuilt")
        self.assertNotIn("private", str(log.call_args_list))

    def test_empty_insert_only_explains_the_current_load(self):
        key = SDL + "LSACM"
        versions = {key: ["post", "same"], TABLE: "unchanged"}
        report = {key: {"before": ["pre", "same"], "after": ["post", "same"]}}
        self.assertEqual(comparison_versions(versions, report)[key], ["pre", "same"])
        for update in (["post", "changed"], ["later correction", "same"]):
            self.assertIsNone(comparison_versions({key: update}, report)[key])
        self.assertIsNone(comparison_versions(versions, {})[key])
        self.assertEqual(versions[key], ["post", "same"])
        self.assertNotIn(key, comparison_versions({}, report))

    @patch("builtins.print")
    def test_optional_read_timeouts_cannot_block_the_loader_or_enable_reuse(self, _):
        for stalled_read in (1, 2, 3, 4):
            with self.subTest(stalled_read=stalled_read), TemporaryDirectory() as tmp:
                cursor = Mock()
                reads = []
                procedures = []

                def execute(sql, **kwargs):
                    if sql.startswith("CALL"):
                        procedures.append((sql, kwargs))
                        row = dict(run_id=1) if "REFRESH" in sql else dict(status="incremental", inserted=0)
                        cursor.fetchone.return_value = ({"results": [dict(feed="LSACM", **row)]},)
                    else:
                        reads.append(kwargs)
                        if len(reads) == stalled_read:
                            raise TimeoutError()
                        cursor.fetchone.return_value = (123,) * 8
                        cursor.fetchall.return_value = [("LSACM", 1, 2, 3, 4)]
                    return cursor

                cursor.execute.side_effect = execute
                refresh_sdl(cursor, Path(tmp))
                self.assertEqual(procedures, [("CALL DATA_LAKE.SDL.SP_META_REFRESH_ALL()", {}),
                                              ("CALL DATA_LAKE.SDL.SP_INCREMENTAL_LOAD_ALL()", {})])
                self.assertEqual(reads, [{"timeout": 15}] * stalled_read)
                self.assertEqual(json.loads((Path(tmp) / "sdl-load.json").read_text()), {})

    @patch("selection_metadata.metadata", return_value={})
    def test_required_procedure_errors_remain_fatal(self, _):
        success = Mock()
        success.fetchone.return_value = ({"results": []},)
        for calls in ([TimeoutError()], [success, TimeoutError()]):
            cursor = Mock()
            cursor.execute.side_effect = calls
            with TemporaryDirectory() as tmp, self.assertRaises(TimeoutError):
                refresh_sdl(cursor, Path(tmp))

    @patch("selection_metadata.metadata")
    def test_both_procedures_must_confirm_the_feed(self, read):
        before = {SDL + f: ["before", "same"] for f in FEEDS}
        after = {SDL + f: ["after", "same"] for f in FEEDS}
        after[SDL + "LSDEPLCM"][1] = "changed"
        read.side_effect = [before, after]
        cursor = Mock()
        refresh = {"results": [{"feed": "LSACM", "run_id": "ok"}, {"feed": "LSPLCM", "status": "error"},
                               {"feed": "LSDEPLCM", "run_id": "ok"}]}
        load = {"results": [dict(feed=f, status="incremental", inserted=0) for f in FEEDS]}
        cursor.execute.return_value.fetchone.side_effect = [(json.dumps(refresh),), (load,)]
        with TemporaryDirectory() as tmp:
            refresh_sdl(cursor, Path(tmp))
            self.assertEqual(json.loads((Path(tmp) / "sdl-load.json").read_text()),
                             {SDL + "LSACM": {"before": ["before", "same"], "after": ["after", "same"]}})

    @patch.dict(os.environ, GITHUB_RUN_ID="3")
    @patch("scheduled_selection.subprocess.run")
    @patch("scheduled_selection.subprocess.check_output")
    def test_no_fallback_past_failed_or_rerun_job(self, listing, download):
        first = dict(databaseId=1, displayTitle="dbt daily", attempt=1, conclusion="success")
        for update in [dict(attempt=2), dict(conclusion="failure"), dict(conclusion="")]:
            listing.return_value = json.dumps([first, dict(first, databaseId=2, **update)])
            self.assertEqual(previous(Path("."), "daily"), {})
            download.assert_not_called()
