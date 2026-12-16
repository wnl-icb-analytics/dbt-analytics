import copy
import io
import json
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from full_refresh_label import pull_numbers
from indicator_definitions_changed import changes, main as check_definitions
from validate_dbt_models import UEC_PARENT, build_selection, main


class BuildSelectionTests(unittest.TestCase):
    def test_each_code_model_adds_parent_and_keeps_original_tests(self):
        for name in ("int_sus_uec_diagnosis", "int_sus_uec_procedure"):
            with self.subTest(name=name):
                nodes = [
                    {"name": name, "resource_type": "model"},
                    {"name": "relationship_with_deferred_parent", "resource_type": "test"},
                ]
                selection, mode = build_selection(nodes, ["state:modified+"])
                self.assertEqual(mode, "cautious")
                self.assertEqual(set(selection), {
                    name, UEC_PARENT, "relationship_with_deferred_parent",
                })

    def test_uec_parent_already_selected_keeps_pr_selectors(self):
        nodes = [
            {"name": "int_sus_uec_procedure", "resource_type": "model"},
            {"name": UEC_PARENT, "resource_type": "model"},
        ]
        selectors = ["state:modified", "state:modified+,+state:modified"]
        self.assertEqual(build_selection(nodes, selectors), (selectors, "eager"))


class BuildCommandTests(unittest.TestCase):
    def run_build(self, target, *flags, nodes=None):
        if nodes is None:
            nodes = [
                {"name": "int_sus_uec_diagnosis", "resource_type": "model"},
                {"name": "original_relationship_test", "resource_type": "test"},
            ]
        listed = subprocess.CompletedProcess(
            [], 0, stdout="\n".join(json.dumps(node) for node in nodes), stderr=""
        )
        with patch("sys.argv", [
            "validate_dbt_models.py", "--target", target, "--state", "state",
            "--select", "state:modified+", "tag:indicator_definitions+", *flags,
        ]), patch("validate_dbt_models.subprocess.run", return_value=listed) as run:
            main()
        if not nodes:
            self.assertEqual(run.call_count, 1)
            self.assertEqual(run.call_args.args[0][:2], ["dbt", "ls"])
            return None
        self.assertEqual(run.call_count, 2)
        listing, building = [call.args[0] for call in run.call_args_list]
        self.assertEqual(listing[listing.index("--target") + 1], target)
        self.assertIn("state:modified+", listing)
        self.assertIn("tag:indicator_definitions+", listing)
        self.assertEqual(building[building.index("--target") + 1], target)
        self.assertEqual(listing[listing.index("--indirect-selection") + 1], "eager")
        for command in (listing, building):
            self.assertEqual(command[command.index("--exclude") + 1], "tag:reconciliation")
        self.assertTrue(run.call_args.kwargs["check"])
        return building

    def test_empty_selection_skips_build(self):
        self.assertIsNone(self.run_build("prod", nodes=[]))

    def test_build_reuses_original_selectors_and_eager_tests(self):
        nodes = [
            {"name": "int_sus_apc_diagnosis", "resource_type": "model"},
            {"name": "original_relationship_test", "resource_type": "test"},
        ]
        for target in ("dev", "prod"):
            with self.subTest(target=target):
                command = self.run_build(target, nodes=nodes)
                self.assertEqual(command[command.index("--select") + 1:command.index("--exclude")],
                                 ["state:modified+", "tag:indicator_definitions+"])
                self.assertEqual(command[command.index("--indirect-selection") + 1], "eager")

    def test_production_refreshes_parent_without_deferral(self):
        command = self.run_build("prod")
        for name in ("int_sus_uec_diagnosis", UEC_PARENT, "original_relationship_test"):
            self.assertIn(name, command)
        self.assertEqual(command[command.index("--indirect-selection") + 1], "cautious")
        self.assertNotIn("--defer", command)
        self.assertNotIn("--favor-state", command)

    def test_dev_keeps_production_deferral(self):
        command = self.run_build("dev")
        self.assertIn("--defer", command)
        self.assertIn("--favor-state", command)

    def test_full_refresh_is_opt_in(self):
        for target in ("dev", "prod"):
            with self.subTest(target=target):
                self.assertNotIn("--full-refresh", self.run_build(target))
                self.assertIn("--full-refresh", self.run_build(target, "--full-refresh"))


class FullRefreshLabelTests(unittest.TestCase):
    def test_reads_trailing_pull_request_number(self):
        self.assertEqual(pull_numbers([
            "feat: add columns to stg_lsacm (#1531)",
            "fix: follow up on issue (#12) (#1532)",
            "chore: direct commit without a pull request",
            "fix: mentions (#99) mid-subject",
        ]), [1531, 1532])


ARCHIVE = "macros/governance/archive_indicator_definitions.sql"


def manifest(meta=None, columns=None, macro_sql="archive", helper_sql="comment"):
    return {
        "nodes": {
            "model.wnl_analytics.fct_base": {
                "resource_type": "model", "name": "fct_base",
                "config": {"meta": {"indicator": {"id": "IND_BASE"}}},
            },
            "model.wnl_analytics.fct_x": {
                "resource_type": "model", "name": "fct_x",
                "config": {"meta": {"owner": {"name": "Team"}, **(meta or {})}},
                "columns": columns or {},
            },
        },
        "macros": {
            "macro.wnl_analytics.extract_indicator_metadata": {
                "original_file_path": "macros/governance/extract_indicator_metadata.sql",
                "macro_sql": "extract",
            },
            "macro.wnl_analytics.archive_usage": {
                "original_file_path": ARCHIVE, "macro_sql": macro_sql,
                "depends_on": {"macros": ["macro.wnl_analytics.generate_history_table_comment"]},
            },
            "macro.wnl_analytics.generate_history_table_comment": {
                "original_file_path": "macros/overrides/generate_history_table_comment.sql",
                "macro_sql": helper_sql,
            },
            "macro.wnl_analytics.unrelated": {"original_file_path": "macros/other.sql", "macro_sql": "x"},
        },
    }


class IndicatorDefinitionsChangedTests(unittest.TestCase):
    INDICATOR = {"indicator": {"id": "IND_X", "name_short": "X"}}

    def test_identical_metadata_is_unchanged(self):
        self.assertEqual(changes(manifest(self.INDICATOR), manifest(self.INDICATOR)), [])

    def test_unrelated_meta_change_is_unchanged(self):
        current = manifest(self.INDICATOR)
        current["nodes"]["model.wnl_analytics.fct_x"]["config"]["meta"]["owner"] = {"name": "Other"}
        self.assertEqual(changes(manifest(self.INDICATOR), current), [])

    def test_model_indicator_change(self):
        current = copy.deepcopy(self.INDICATOR)
        current["indicator"]["name_short"] = "Y"
        self.assertEqual(changes(manifest(self.INDICATOR), manifest(current)), ["fct_x"])

    def test_added_and_removed_indicators(self):
        self.assertEqual(changes(manifest(), manifest(self.INDICATOR)), ["fct_x"])
        self.assertEqual(changes(manifest(self.INDICATOR), manifest()), ["fct_x"])

    def test_column_indicator_change(self):
        columns = {"flag": {"meta": {"indicator": {"id": "IND_C"}}}}
        changed = {"flag": {"meta": {"indicator": {"id": "IND_D"}}}}
        self.assertEqual(changes(manifest(columns=columns), manifest(columns=changed)), ["fct_x"])

    def test_inherited_column_indicator_is_ignored(self):
        inherited = {"flag": {"meta": {"indicator": {"id": "IND_X"}}}}
        self.assertEqual(changes(manifest(self.INDICATOR), manifest(self.INDICATOR, inherited)), [])

    def test_archive_macro_and_helper_changes(self):
        self.assertEqual(changes(manifest(macro_sql="a"), manifest(macro_sql="b")), ["macro archive_usage"])
        self.assertEqual(changes(manifest(helper_sql="a"), manifest(helper_sql="b")),
                         ["macro generate_history_table_comment"])

    def test_macro_line_endings_and_unrelated_macros_are_ignored(self):
        current = manifest(macro_sql="a\r\nb")
        current["macros"]["macro.wnl_analytics.unrelated"]["macro_sql"] = "y"
        self.assertEqual(changes(manifest(macro_sql="a\nb"), current), [])

    def test_indicator_list_change(self):
        indicators = {"indicators": [{"id": "IND_A"}, {"id": "IND_B"}]}
        changed = {"indicators": [{"id": "IND_A"}, {"id": "IND_C"}]}
        self.assertEqual(changes(manifest(indicators), manifest(changed)), ["fct_x"])

    def test_unexpected_manifest_shape_fails(self):
        for drop in ("nodes", "macros"):
            with self.subTest(drop=drop):
                current = manifest(self.INDICATOR)
                current[drop] = {}
                with self.assertRaises(ValueError):
                    changes(manifest(self.INDICATOR), current)

    def test_main_reports_changed_when_comparison_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = os.path.join(tmp, "output")
            with patch.dict(os.environ, {"GITHUB_OUTPUT": output}), redirect_stdout(io.StringIO()):
                self.assertTrue(check_definitions(os.path.join(tmp, "missing.json"), output))
            with open(output, encoding="utf-8") as f:
                self.assertEqual(f.read(), "changed=true\n")


if __name__ == "__main__":
    unittest.main()
