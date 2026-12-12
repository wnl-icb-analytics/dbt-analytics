import json
import os
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from observe_csds import RAW, STAGING, compare, lineage, previous_state, snapshot


class SnapshotTests(unittest.TestCase):
    def sample(self, token, source="Example"):
        cursor = Mock()
        view = {"name": "Example", "text": f'select * from "Data_Store_CSDS"."CSDS"."{source}"'}
        cursor.execute.return_value.fetchall.side_effect = [[view], []]
        cursor.execute.return_value.fetchone.return_value = {"T0": token}
        return snapshot(cursor)["inputs"]

    def test_change_token_tracks_corrections_even_if_row_counts_match(self):
        self.assertNotEqual(self.sample(1), self.sample(2))

    def test_refuse_unknown_mapping_or_missing_token(self):
        with self.assertRaises(ValueError):
            self.sample(1, "Other")
        with self.assertRaises(ValueError):
            self.sample(None)


class LineageTests(unittest.TestCase):
    def setUp(self):
        self.parent = {
            "database": "STAGING", "schema": "DBT_RAW", "relation_name": "STAGING.DBT_RAW.raw_csds_a",
            "config": {"materialized": "view"}, "depends_on": {"nodes": ["source.a"]},
        }
        table = {
            "database": "STAGING", "schema": "CSDS", "relation_name": "STAGING.CSDS.stg_csds_a",
            "alias": "stg_csds_a", "config": {"materialized": "table"},
            "depends_on": {"nodes": [RAW + "a"]},
        }
        nodes = {RAW + "a": self.parent, STAGING + "a": table}
        self.manifest = {
            "nodes": nodes,
            "sources": {"source.a": {"name": "A", "relation_name": '"DATA_LAKE"."CSDS"."A"'}},
        }
        self.results = {"results": [
            dict(unique_id=key, status="success", compiled_code="select 1", relation_name=n["relation_name"])
            for key, n in nodes.items()
        ]}

    def test_include_upstream_view_sql_and_configuration(self):
        names, first = lineage(self.manifest, self.results, ["A"])
        self.assertEqual(names, ["STG_CSDS_A"])
        self.results["results"][0]["compiled_code"] = "select 2"
        _, second = lineage(self.manifest, self.results, ["A"])
        self.assertNotEqual(first, second)
        self.parent["config"]["tags"] = ["changed"]
        self.assertNotEqual(second, lineage(self.manifest, self.results, ["A"])[1])

    def test_refuse_incomplete_sources_clock_dependencies_and_failed_parents(self):
        with self.assertRaises(ValueError):
            lineage(self.manifest, self.results, [])
        parent = self.results["results"][0]
        parent["compiled_code"] = "select CURRENT_DATE()"
        with self.assertRaises(ValueError):
            lineage(self.manifest, self.results, ["A"])
        parent.update(status="skipped", compiled_code="select 1")
        with self.assertRaises(KeyError):
            lineage(self.manifest, self.results, ["A"])


def sample(version, rows=10, inputs="same"):
    return {"inputs": inputs, "tables": {"A": {"version": version, "rows": rows}}}


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        self.previous, _ = compare(sample(0), sample(1), None, ["A"], "sql")

    def test_candidate_needs_matching_inputs_code_and_untouched_previous_target(self):
        self.assertEqual(set(self.previous), {"inputs", "code", "targets"})
        for before, after, code, candidate in [
            (sample(1), sample(2), "sql", True),
            (sample(1), sample(2), "changed", False),
            (sample(1, inputs="new"), sample(2, inputs="new"), "sql", False),
            (sample("replaced"), sample(2), "sql", False),
            ({"inputs": "same", "tables": {}}, sample(2), "sql", False),
        ]:
            with self.subTest(before=before, code=code):
                _, message = compare(before, after, self.previous, ["A"], code)
                self.assertEqual("candidate" in message, candidate)

    def test_no_baseline_after_mid_build_change_missing_rebuild_or_unexplained_count_change(self):
        for after in [sample(2, inputs="new"), {"inputs": "same", "tables": {}}, sample(1), sample(2, 9)]:
            with self.subTest(after=after):
                self.assertIsNone(compare(sample(1), after, self.previous, ["A"], "sql")[0])

    @patch.dict(os.environ, GITHUB_RUN_ID="3")
    @patch("observe_csds.subprocess.run")
    @patch("observe_csds.subprocess.check_output")
    def test_no_fallback_past_failed_or_rerun_daily_build(self, listing, download):
        first = dict(databaseId=1, displayTitle="dbt daily", attempt=1, conclusion="success")
        for update in [dict(attempt=2), dict(conclusion="failure"), dict(conclusion="")]:
            listing.return_value = json.dumps([first, dict(first, databaseId=2, **update)])
            self.assertIsNone(previous_state(Path(".")))
            download.assert_not_called()

    @patch.dict(os.environ, GITHUB_RUN_ID="3")
    @patch("observe_csds.subprocess.run")
    @patch("observe_csds.subprocess.check_output")
    def test_no_fallback_when_the_previous_daily_artifact_is_missing(self, listing, download):
        daily = dict(displayTitle="dbt daily", attempt=1, conclusion="success")
        listing.return_value = json.dumps([dict(daily, databaseId=i) for i in [3, 2, 1]])
        download.return_value.returncode = 1
        self.assertIsNone(previous_state(Path(".")))
        download.assert_called_once()
        self.assertEqual(download.call_args.args[0][:4], ["gh", "run", "download", "2"])
