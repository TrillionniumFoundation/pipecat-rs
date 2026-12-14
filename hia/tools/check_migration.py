#!/usr/bin/env python3
"""Check migration registration against actual Cargo packages and HIA modules.

This is a hosted inventory consistency gate. It does not establish semantic
parity, validate completion evidence, or authorize reference retirement.
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import sys
import tomllib


ROOT = Path(__file__).resolve().parents[2]
COMPONENT = re.compile(r"[A-Za-z_][A-Za-z_0-9]{0,127}\Z")
CRATE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}\Z")
STATUSES = {"NOT_STARTED", "PARTIAL_NATIVE_COMPONENTS", "COMPLETE_NATIVE"}


def unique_object(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate JSON key: " + key)
        value[key] = item
    return value


def reject_constant(value):
    raise ValueError("non-JSON numeric constant: " + value)


def safe_module(value):
    return (isinstance(value, str) and bool(value)
            and all(COMPONENT.fullmatch(part) for part in value.split("/")))


def check(root=ROOT):
    root = Path(root).resolve()
    errors, inputs, actual_crates, actual_modules = [], {}, {}, {}
    registered, owners, dependencies = set(), {}, {}

    def fail(code, message):
        errors.append(dict(code=code, message=message))

    def read(path):
        relative = path.relative_to(root).as_posix()
        if not path.is_file() or path.is_symlink() or path.resolve() != path:
            raise ValueError("expected an ordinary unsymlinked file: " + relative)
        raw = path.read_bytes()
        inputs[relative] = hashlib.sha256(raw).hexdigest()
        return raw

    def read_json(path):
        return json.loads(read(path), object_pairs_hook=unique_object,
                          parse_constant=reject_constant)

    def module_list(value, where):
        if not isinstance(value, list):
            fail("MODULE_LIST", where + " must be a list")
            return []
        result = []
        for name in value:
            if not safe_module(name):
                fail("UNSAFE_MODULE", where + " has an unsafe module path: " + repr(name))
            elif name in result:
                fail("DUPLICATE_MODULE", where + " repeats " + name)
            else:
                result.append(name)
        return result

    def register(names, where):
        for name in names:
            if name in owners:
                fail("DUPLICATE_REGISTRATION", name + " is registered by both " + owners[name] + " and " + where)
            else:
                owners[name] = where
            registered.add(name)

    # Read package names from Cargo itself rather than trusting directory names
    # or counts declared by the migration document.
    try:
        manifests = sorted((root / "rust/crates").glob("*/Cargo.toml"))
        if not manifests:
            fail("CRATE_INVENTORY", "no rust/crates/*/Cargo.toml manifests found")
        for manifest in manifests:
            try:
                package = tomllib.loads(read(manifest).decode("utf-8")).get("package", {})
                name = package.get("name") if isinstance(package, dict) else None
                if not isinstance(name, str) or not CRATE.fullmatch(name):
                    raise ValueError("missing or unsupported Cargo package name")
                if name in actual_crates:
                    fail("DUPLICATE_CRATE", "Cargo package appears in multiple manifests: " + name)
                actual_crates[name] = manifest.relative_to(root).as_posix()
            except (OSError, ValueError) as error:
                fail("CRATE_MANIFEST", str(manifest.relative_to(root)) + ": " + str(error))
        for path in sorted((root / "hia").rglob("*")):
            if path.suffix not in (".hia", ".hepta"):
                continue
            name = path.relative_to(root / "hia").with_suffix("").as_posix()
            if not safe_module(name):
                fail("UNSAFE_MODULE", "actual source has an unsafe module path: " + name)
                continue
            try:
                read(path)
            except (OSError, ValueError) as error:
                fail("MODULE_SOURCE", str(error))
                continue
            if name in actual_modules:
                fail("DUPLICATE_MODULE", "both .hia and .hepta define " + name)
            actual_modules[name] = path
    except OSError as error:
        fail("INVENTORY_IO", str(error))

    try:
        data = read_json(root / "hia/migration.json")
        if not isinstance(data, dict) or data.get("schema") != "pipecat.hia.migration.v1":
            raise ValueError("expected pipecat.hia.migration.v1 object")
    except (OSError, ValueError) as error:
        fail("MIGRATION_DOCUMENT", str(error))
        data = {}

    rows = data.get("crates")
    if not isinstance(rows, list):
        fail("CRATE_ROWS", "crates must be a list")
        rows = []
    declared_crates, counts = {}, Counter()
    for index, row in enumerate(rows):
        where = "crates[" + str(index) + "]"
        if not isinstance(row, dict):
            fail("CRATE_ROW", where + " must be an object")
            continue
        name = row.get("crate")
        if not isinstance(name, str) or not CRATE.fullmatch(name):
            fail("CRATE_ROW", where + " has an invalid crate name")
            continue
        if name in declared_crates:
            fail("DUPLICATE_CRATE", "migration repeats crate: " + name)
        modules = module_list(row.get("native_modules"), where + ".native_modules")
        declared_crates[name] = modules
        manifest = row.get("manifest")
        if name not in actual_crates or manifest != actual_crates.get(name):
            fail("CRATE_MANIFEST", name + " manifest must match its actual Cargo package path")
        status, replaced = row.get("status"), row.get("whole_crate_replaced")
        if not isinstance(status, str) or status not in STATUSES:
            fail("CRATE_STATUS", name + " has an unknown status")
        else:
            counts[status] += 1
            expected_replaced = status == "COMPLETE_NATIVE"
            expected_modules = status != "NOT_STARTED"
            if type(replaced) is not bool or replaced != expected_replaced or bool(modules) != expected_modules:
                fail("CRATE_STATUS", name + " status, native_modules and whole_crate_replaced disagree")
    if set(declared_crates) != set(actual_crates):
        fail("CRATE_SET", "migration/Cargo package sets differ; missing="
             + repr(sorted(set(actual_crates) - set(declared_crates))) + "; extra="
             + repr(sorted(set(declared_crates) - set(actual_crates))))
    expected_counts = dict(crate_count=len(actual_crates),
                           complete_crates=counts["COMPLETE_NATIVE"],
                           partial_crates=counts["PARTIAL_NATIVE_COMPONENTS"],
                           not_started_crates=counts["NOT_STARTED"])
    for key, expected in expected_counts.items():
        if type(data.get(key)) is not int or data[key] != expected:
            fail("COUNT", key + " must be " + str(expected))
    if len(rows) != len(actual_crates):
        fail("CRATE_COUNT", "crate row count must match the actual Cargo inventory")

    mapping = data.get("native_component_mapping")
    if not isinstance(mapping, dict):
        fail("MAPPING", "native_component_mapping must be an object")
        mapping = {}
    parsed_mapping = {}
    for name, value in mapping.items():
        if name not in actual_crates:
            fail("MAPPING", "mapping names an unknown Cargo package: " + name)
        where = "native_component_mapping." + name
        parsed_mapping[name] = module_list(value, where)
        register(parsed_mapping[name], where)
    for name, modules in declared_crates.items():
        if set(modules) != set(parsed_mapping.get(name, [])):
            fail("MAPPING", name + " native_modules differ from native_component_mapping")
    for key, value in data.items():
        if key.startswith("native_") and key.endswith("_components"):
            register(module_list(value, key), key)
    if registered != set(actual_modules):
        fail("MODULE_SET", "registered/actual module sets differ; unregistered="
             + repr(sorted(set(actual_modules) - registered)) + "; missing_sources="
             + repr(sorted(registered - set(actual_modules))))

    # Dependencies may be shared freely. Inventory registration above gives a
    # module one primary owner; the per-crate list deliberately mirrors it.
    for name, source in actual_modules.items():
        try:
            abi = read_json(source.with_suffix(".abi.json"))
            if not isinstance(abi, dict) or abi.get("schema") != "pipecat.hia.abi.v1":
                raise ValueError("expected pipecat.hia.abi.v1 object")
            deps = module_list(abi.get("dependencies", []), name + " dependencies")
            dependencies[name] = deps
            for dependency in deps:
                if dependency not in actual_modules:
                    fail("DEPENDENCY", name + " depends on missing module " + dependency)
        except (OSError, ValueError) as error:
            fail("MODULE_ABI", name + ": " + str(error))
    visited, active = set(), set()

    def visit(name):
        if name in active:
            fail("DEPENDENCY_CYCLE", "dependency cycle at " + name)
        elif name not in visited:
            active.add(name)
            for dependency in dependencies.get(name, []):
                visit(dependency)
            active.remove(name)
            visited.add(name)

    for name in dependencies:
        visit(name)

    gates = data.get("blockers")
    if not isinstance(gates, list) or not gates:
        fail("GATES", "blockers must be a nonempty list of explicit gates")
        gates = []
    gate_ids, open_gates = set(), []
    for gate in gates:
        if (not isinstance(gate, dict) or not isinstance(gate.get("id"), str)
                or not COMPONENT.fullmatch(gate["id"]) or gate.get("status") not in ("OPEN", "CLOSED")):
            fail("GATES", "each gate needs a safe id and OPEN or CLOSED status")
            continue
        if gate["id"] in gate_ids:
            fail("GATES", "duplicate gate id: " + gate["id"])
        gate_ids.add(gate["id"])
        if gate["status"] == "OPEN":
            open_gates.append(gate["id"])
    whole, retirement = data.get("whole_project_rewritten"), data.get("reference_retirement_allowed")
    if type(whole) is not bool or type(retirement) is not bool:
        fail("WHOLE_PROJECT", "project and reference-retirement flags must be booleans")
    if whole is True and (open_gates or counts["COMPLETE_NATIVE"] != len(actual_crates) or not actual_crates):
        fail("WHOLE_PROJECT", "whole_project_rewritten requires every crate complete and every gate closed")
    if retirement is True and whole is not True:
        fail("REFERENCE_RETIREMENT", "reference_retirement_allowed requires whole_project_rewritten")

    return dict(schema="pipecat.hia.migration-check.v1", status="FAIL" if errors else "PASS",
                registration_consistency_only=True, semantic_acceptance=False,
                root=str(root), crate_count=len(actual_crates), module_count=len(actual_modules),
                registered_module_count=len(registered), counts=expected_counts,
                open_gates=sorted(open_gates), errors=errors, inputs=dict(sorted(inputs.items())))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = check(args.root)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({key: report[key] for key in
                     ("status", "crate_count", "module_count", "registration_consistency_only")}))
    for error in report["errors"]:
        print(error["code"] + ": " + error["message"], file=sys.stderr)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
