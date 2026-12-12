import json
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from scheduled_selection import previous, safe_difference
from selection_metadata import FEEDS, no_new_rows, normalise, refresh_sdl, tokens
from selection_plan import PREFIX, baseline, digest, plan, relations, signatures

SOURCE = "source.wnl_analytics.feed.example"
RAW = PREFIX + "raw_example"
TABLE = PREFIX + "stg_example"
FACT = PREFIX + "fct_example"
OTHER = PREFIX + "other"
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

    def test_row_count_disagreement_blocks_a_fresh_baseline(self):
        results = [{"unique_id": k, "status": "success", "compiled_code": "select 1",
                    "relation_name": n["relation_name"]} for k, n in self.nodes.items()]
        saved = baseline(self.graph, self.selected, results, self.inputs(), self.inputs(),
                         self.versions, self.versions, set(), {TABLE})
        self.assertEqual(set(saved), {OTHER})

    def test_changed_seed_and_date_dependent_slam(self):
        seed = "seed.wnl_analytics.example"
        self.nodes[seed] = node("seed")
        self.nodes[seed]["checksum"] = {"name": "sha256", "checksum": "one"}
        self.selected.add(seed)
        self.nodes[FACT]["depends_on"]["nodes"].append(seed)
        prior = self.state()
        self.nodes[seed]["checksum"]["checksum"] = "two"
        self.assertEqual(self.reused(prior), {TABLE, OTHER})
        slam = PREFIX + "stg_lsplcm"
        self.nodes[slam] = node("incremental", SOURCE)
        self.nodes[slam]["raw_code"] = "select current_date()"
        self.selected.add(slam)
        tomorrow = signatures(self.graph, self.selected, self.versions, "env", "2026-01-02")
        self.assertIn(slam, self.inputs())
        self.assertNotEqual(self.inputs()[slam], tomorrow[slam])

    def test_reused_target_modified_mid_build_has_no_baseline(self):
        final = dict(self.versions, **{TABLE: "replaced"})
        saved = baseline(self.graph, self.selected, [], self.inputs(), self.inputs(),
                         self.versions, final, {TABLE, FACT, OTHER})
        self.assertNotIn(TABLE, saved)

    def test_unselected_stored_parent_is_an_input_but_views_are_traversed(self):
        self.selected = {FACT}
        self.assertEqual(set(relations(self.graph, self.selected)), {TABLE, FACT})
        self.selected = {TABLE}
        self.assertEqual(set(relations(self.graph, self.selected)), {SOURCE, RAW, TABLE})

    def test_snapshot_incremental_and_seed_remain_in_build(self):
        for kind in ["snapshot", "incremental", "seed"]:
            self.nodes[TABLE]["config"]["materialized"] = kind
            self.assertEqual(self.reused(self.state()), {OTHER})

    def test_mixed_test_keeps_both_sides_and_descendants(self):
        self.nodes[TEST] = node("test", TABLE, OTHER)
        self.selected.add(TEST)
        prior = self.state()
        self.versions[OTHER] = "changed"
        self.assertFalse(self.reused(prior))
        self.assertFalse(safe_difference(self.nodes, self.selected, {OTHER, RAW}, {TABLE, FACT}))
        self.assertTrue(safe_difference(self.nodes, self.selected, {RAW}, {TABLE, FACT, OTHER}))

    def test_unexpected_model_or_unit_test_difference_blocks_plan(self):
        self.assertFalse(safe_difference(self.nodes, self.selected, {OTHER, RAW}, {TABLE}))
        self.assertFalse(safe_difference(self.nodes, self.selected, self.selected | {"extra"}, {TABLE}))
        self.graph["unit_tests"]["unit_test.example"] = node("unit_test", TABLE)
        self.selected.add("unit_test.example")
        self.assertEqual(self.reused(self.state()), {OTHER})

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

    def test_slam_needs_one_explicit_zero_per_feed(self):
        rows = [dict(feed=k, status="incremental", inserted=0) for k in sorted(FEEDS)]
        self.assertTrue(no_new_rows({"results": rows}))
        for problem in [dict(inserted=2), dict(inserted=None), dict(status="rebuilt"),
                        dict(status="error"), dict(inserted=False)]:
            self.assertFalse(no_new_rows({"results": [dict(rows[0], **problem), *rows[1:]]}))
        self.assertFalse(no_new_rows({"results": rows[1:]}))
        self.assertFalse(no_new_rows({"results": [*rows, rows[0]]}))

    @patch("selection_metadata.metadata", side_effect=ValueError())
    def test_unavailable_metadata_does_not_block_loader(self, _):
        cursor = Mock()
        cursor.execute.return_value.fetchone.return_value = ('{}',)
        with TemporaryDirectory() as tmp:
            refresh_sdl(cursor, Path(tmp))
            self.assertEqual([c.args[0] for c in cursor.execute.call_args_list],
                             ["CALL DATA_LAKE.SDL.SP_META_REFRESH_ALL()",
                              "CALL DATA_LAKE.SDL.SP_INCREMENTAL_LOAD_ALL()"])
            self.assertFalse((Path(tmp) / "slam-load.json").exists())

    @patch.dict(os.environ, GITHUB_RUN_ID="3")
    @patch("scheduled_selection.subprocess.run")
    @patch("scheduled_selection.subprocess.check_output")
    def test_no_fallback_past_failed_or_rerun_job(self, listing, download):
        first = dict(databaseId=1, displayTitle="dbt daily", attempt=1, conclusion="success")
        for update in [dict(attempt=2), dict(conclusion="failure"), dict(conclusion="")]:
            listing.return_value = json.dumps([first, dict(first, databaseId=2, **update)])
            self.assertEqual(previous(Path("."), "daily"), {})
            download.assert_not_called()
