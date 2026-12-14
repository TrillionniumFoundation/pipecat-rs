"""Exercise the hosted migration gate used before native compilation/execution.

The fixtures deliberately contain source placeholders: registration checking
must never be mistaken for HIA compilation or behavioral qualification.
"""
from __future__ import annotations

from contextlib import contextmanager
import copy
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
TOOLS = ROOT / "hia/tools"
spec = importlib.util.spec_from_file_location("pipecat_check_migration", TOOLS / "check_migration.py")
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


class MigrationNativeGateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.document = json.loads((ROOT / "hia/migration.json").read_text())
        cls.manifests = {p.relative_to(ROOT): p.read_bytes()
                         for p in (ROOT / "rust/crates").glob("*/Cargo.toml")}
        cls.modules = {}
        for path in (ROOT / "hia").rglob("*"):
            if path.suffix in (".hia", ".hepta") and path.is_file():
                cls.modules[path.relative_to(ROOT)] = path.with_suffix(".abi.json").read_bytes()

    @contextmanager
    def fixture(self):
        with tempfile.TemporaryDirectory(prefix="pipecat-migration-gate-") as directory:
            root = Path(directory)
            for relative, raw in self.manifests.items():
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(raw)
            for relative, abi in self.modules.items():
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("hia-asm.v1 hepta.hia.program.v8 inventory_fixture\n")
                path.with_suffix(".abi.json").write_bytes(abi)
            document = copy.deepcopy(self.document)
            self.write(root, document)
            yield root, document

    @staticmethod
    def write(root, document):
        (root / "hia/migration.json").write_text(json.dumps(document, indent=2) + "\n")

    def rejected(self, root, code):
        report = checker.check(root)
        self.assertEqual(report["status"], "FAIL", report)
        self.assertIn(code, {error["code"] for error in report["errors"]}, report["errors"])
        self.assertTrue(report["registration_consistency_only"])
        self.assertFalse(report["semantic_acceptance"])
        return report

    def test_current_main_registration_matches_actual_52_packages(self):
        report = checker.check(ROOT)
        self.assertEqual(report["status"], "PASS", report["errors"])
        self.assertEqual(report["crate_count"], 52)
        self.assertEqual(report["module_count"], len(self.modules))
        self.assertEqual(report["registered_module_count"], len(self.modules))
        self.assertEqual(report["errors"], [])
        self.assertTrue(report["registration_consistency_only"])
        self.assertFalse(report["semantic_acceptance"])
        self.assertIn("hia/migration.json", report["inputs"])
        self.assertTrue(all(p.as_posix() in report["inputs"] for p in self.manifests))

    def test_deleted_crate_cannot_be_hidden_by_adjusting_counts(self):
        with self.fixture() as (root, data):
            row = next(row for row in data["crates"] if row["status"] == "NOT_STARTED")
            data["crates"].remove(row)
            data["crate_count"] -= 1
            data["not_started_crates"] -= 1
            self.write(root, data)
            result = self.rejected(root, "CRATE_SET")
            self.assertEqual(result["crate_count"], 52)

    def test_missing_and_unregistered_native_sources_are_rejected(self):
        with self.fixture() as (root, _):
            (root / next(iter(self.modules))).unlink()
            self.rejected(root, "MODULE_SET")
        with self.fixture() as (root, _):
            path = root / "hia/extra/unregistered.hia"
            path.parent.mkdir()
            path.write_text("hia-asm.v1 hepta.hia.program.v8 unregistered\n")
            path.with_suffix(".abi.json").write_text('{"schema":"pipecat.hia.abi.v1"}')
            self.rejected(root, "MODULE_SET")

    def test_mapping_status_and_counts_must_agree(self):
        mutations = (
            ("MAPPING", lambda data, row: data["native_component_mapping"][row["crate"]].pop()),
            ("MAPPING", lambda data, row: row["native_modules"].pop()),
            ("COUNT", lambda data, row: data.__setitem__("partial_crates", data["partial_crates"] + 1)),
            ("COUNT", lambda data, row: data.__setitem__("complete_crates", True)),
            ("CRATE_STATUS", lambda data, row: row.__setitem__("whole_crate_replaced", True)),
            ("CRATE_STATUS", lambda data, row: row.__setitem__("status", "NOT_STARTED")),
            ("CRATE_STATUS", lambda data, row: row.__setitem__("status", "COMPLETE_NATIVE")),
        )
        for index, (code, mutate) in enumerate(mutations):
            with self.subTest(case=index), self.fixture() as (root, data):
                row = next(row for row in data["crates"] if row["status"] == "PARTIAL_NATIVE_COMPONENTS")
                mutate(data, row)
                self.write(root, data)
                self.rejected(root, code)

    def test_completion_and_reference_retirement_cannot_bypass_open_gates(self):
        with self.fixture() as (root, data):
            data["whole_project_rewritten"] = True
            self.write(root, data)
            self.rejected(root, "WHOLE_PROJECT")
        with self.fixture() as (root, data):
            data["reference_retirement_allowed"] = True
            self.write(root, data)
            self.rejected(root, "REFERENCE_RETIREMENT")
        with self.fixture() as (root, data):
            for gate in data["blockers"]:
                gate["status"] = "CLOSED"
            data["whole_project_rewritten"] = True
            self.write(root, data)
            # Closing every listed gate still cannot hide unfinished crates.
            self.rejected(root, "WHOLE_PROJECT")
        with self.fixture() as (root, data):
            for index, row in enumerate(data["crates"]):
                if not row["native_modules"]:
                    name = "fixture/complete_" + str(index)
                    path = root / ("hia/" + name + ".hia")
                    path.parent.mkdir(exist_ok=True)
                    path.write_text("hia-asm.v1 hepta.hia.program.v8 fixture\n")
                    path.with_suffix(".abi.json").write_text('{"schema":"pipecat.hia.abi.v1"}')
                    row["native_modules"] = [name]
                    data["native_component_mapping"][row["crate"]] = [name]
                row["status"], row["whole_crate_replaced"] = "COMPLETE_NATIVE", True
            data.update(complete_crates=52, partial_crates=0, not_started_crates=0, whole_project_rewritten=True)
            self.write(root, data)
            # Even consistent COMPLETE_NATIVE rows cannot bypass an OPEN gate.
            self.rejected(root, "WHOLE_PROJECT")
            data["whole_project_rewritten"] = False
            self.write(root, data)
            report = checker.check(root)
            self.assertEqual(report["status"], "PASS", report["errors"])
            self.assertFalse(report["semantic_acceptance"])

    def test_unsafe_aliases_and_duplicate_inventory_entries_are_rejected(self):
        for name in ("../external", "/absolute", "core//queue", "core/./queue", "core\\queue", "cöre/queue"):
            with self.subTest(name=name), self.fixture() as (root, data):
                data["native_runtime_components"].append(name)
                self.write(root, data)
                self.rejected(root, "UNSAFE_MODULE")
        with self.fixture() as (root, data):
            data["crates"].append(copy.deepcopy(data["crates"][0]))
            self.write(root, data)
            self.rejected(root, "DUPLICATE_CRATE")
        with self.fixture() as (root, data):
            data["native_runtime_components"].append(data["native_runtime_components"][0])
            self.write(root, data)
            self.rejected(root, "DUPLICATE_MODULE")
        with self.fixture() as (root, data):
            data["native_numeric_components"].append(data["native_runtime_components"][0])
            self.write(root, data)
            self.rejected(root, "DUPLICATE_REGISTRATION")
        with self.fixture() as (root, data):
            data["crates"][0]["manifest"] = "rust/crates/../Cargo.toml"
            self.write(root, data)
            self.rejected(root, "CRATE_MANIFEST")
        with self.fixture() as (root, _):
            path = root / "hia/migration.json"
            raw = path.read_text()
            path.write_text(raw.replace('"crate_count":', '"crate_count": 52, "crate_count":', 1))
            self.rejected(root, "MIGRATION_DOCUMENT")
        with self.fixture() as (root, _):
            source = root / next(iter(self.modules))
            other = source.with_suffix(".hepta" if source.suffix == ".hia" else ".hia")
            other.write_bytes(source.read_bytes())
            self.rejected(root, "DUPLICATE_MODULE")

    def test_every_actual_module_requires_valid_abi_and_dependencies(self):
        with self.fixture() as (root, _):
            (root / next(iter(self.modules))).with_suffix(".abi.json").unlink()
            self.rejected(root, "MODULE_ABI")
        for dependencies, code in ((["missing/module"], "DEPENDENCY"),
                                   (["../escape"], "UNSAFE_MODULE"),
                                   (["protocol/utf8", "protocol/utf8"], "DUPLICATE_MODULE")):
            with self.subTest(dependencies=dependencies), self.fixture() as (root, _):
                path = (root / next(iter(self.modules))).with_suffix(".abi.json")
                abi = json.loads(path.read_text())
                abi["dependencies"] = dependencies
                path.write_text(json.dumps(abi))
                self.rejected(root, code)
        with self.fixture() as (root, _):
            source = root / next(iter(self.modules))
            name = source.relative_to(root / "hia").with_suffix("").as_posix()
            abi = json.loads(source.with_suffix(".abi.json").read_text())
            abi["dependencies"] = [name]
            source.with_suffix(".abi.json").write_text(json.dumps(abi))
            self.rejected(root, "DEPENDENCY_CYCLE")
        with self.fixture() as (root, _):
            source = root / next(iter(self.modules))
            saved = root / "outside.hia"
            saved.write_bytes(source.read_bytes())
            source.unlink()
            source.symlink_to(saved)
            self.rejected(root, "MODULE_SOURCE")

    def test_verify_writes_failure_report_and_stops_before_build(self):
        with self.fixture() as (root, data):
            tools = root / "hia/tools"
            tools.mkdir()
            for name in ("verify.py", "check_migration.py"):
                shutil.copyfile(TOOLS / name, tools / name)
            (tools / "build.py").write_text("from pathlib import Path\nPath('BUILD_RAN').write_text('unexpected')\n")
            data["crates"].pop()
            data["crate_count"] -= 1
            self.write(root, data)
            output = root / "verification"
            result = subprocess.run([sys.executable, "-I", "-B", str(tools / "verify.py"),
                                     "--hepta", str(root / "unused-toolchain"), "--output", str(output)],
                                    cwd=root, capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 1, (result.stdout, result.stderr))
            self.assertFalse((root / "BUILD_RAN").exists())
            self.assertFalse((output / "native").exists())
            self.assertFalse((output / "tests.json").exists())
            gate = json.loads((output / "migration-check.json").read_text())
            report = json.loads((output / "validation.json").read_text())
            self.assertEqual((gate["status"], report["status"], report["migration_status"]), ("FAIL", "FAIL", "FAIL"))
            self.assertEqual(report["command_returncodes"], [1])
            self.assertEqual(report["tests_run"], 0)
            self.assertIn("migration-check.json", result.stderr)


if __name__ == "__main__":
    unittest.main()
