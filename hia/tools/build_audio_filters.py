#!/usr/bin/env python3
"""Build bounded audio filters with the pinned, fully qualified HIA compiler.

Python checks custody and starts processes. The successor HIA compiler parses
Core assembly and emits each complete Linux x86-64 ELF. No C/Rust/assembly
carrier or external linker is used for the output filters. The full upstream
cold qualification retains its original 180-second budget.
"""
from __future__ import annotations
import argparse
import hashlib
from pathlib import Path
import json
import re
import stat
import subprocess
import sys

HERE = Path(__file__).resolve().parent
HIA = HERE.parent
CONTRACT = "docs/HIA_SELFHOST_CORE_SUPPORT.json"
FILTERS = ("pcm_to_ulaw", "ulaw_to_pcm", "pcm_to_alaw", "alaw_to_pcm")
COLD_CHECKS = frozenset({
    "nested_process_exit_zero", "owned_process_tree_cleanup_confirmed",
    "nested_full_qualification_pass", "source_export_hashes_preserved",
    "origin_hashes_preserved", "export_manifest_matches_qualification",
    "isolated_python_without_site", "no_inherited_seed_or_successor_images",
    "no_inherited_home_or_python_cache", "no_bytecode_cache_created",
    "no_ancestor_git_identity",
})

def sha(raw):
    return hashlib.sha256(raw).hexdigest()

def ordinary(path):
    path = Path(path).absolute()
    if path.is_symlink() or path.resolve() != path or not stat.S_ISREG(path.stat().st_mode):
        raise ValueError("expected an ordinary nonsymlink file: " + str(path))
    return path.read_bytes()

def checkout_identity(root):
    from build import check_toolchain, load_json
    root = root.resolve(strict=True)
    identity = check_toolchain(root)
    head = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], timeout=30).decode().strip()
    if head != identity["commit"]:
        raise ValueError("selfhost qualification requires the exact pinned full checkout")
    raw = ordinary(root / CONTRACT)
    pinned = subprocess.check_output(["git", "-C", str(root), "show", head + ":" + CONTRACT], timeout=30)
    if raw != pinned:
        raise ValueError("selfhost support contract differs from its pinned Git object")
    contract = load_json(raw)
    files = dict(contract["source_identity"]["files"])
    files[CONTRACT] = sha(raw)
    for name, digest in files.items():
        relative = Path(name)
        if relative.is_absolute() or ".." in relative.parts or sha(ordinary(root / relative)) != digest:
            raise ValueError("cold source closure differs: " + name)
    return identity, files

def admit_cold(path, expected):
    """Bind completed local qualification and B3 bytes to the exact source pin.

    These are evidence/custody checks on a trusted build host, not authentication
    against a caller who can replace the tool and all its local evidence.
    """
    from build import load_json
    path = path.absolute()
    raw = ordinary(path)
    report = load_json(raw)
    checks, owner = report.get("checks", {}), report.get("process_owner", {})
    if (report.get("status") != "COLD_SELFHOST_REPLAY_PASS"
            or set(checks) != COLD_CHECKS or any(x is not True for x in checks.values())
            or report.get("qualification_wall_limit_seconds") != 180
            or report.get("source_manifest") != expected
            or owner.get("status") != "OWNED_PROCESS_COMPLETED"
            or owner.get("exit_observed_before_deadline") is not True
            or owner.get("timed_out") is not False
            or owner.get("cleanup", {}).get("complete") is not True
            or owner.get("returncode") != 0):
        raise ValueError("cold replay is not a complete source-bound pass")
    directory = path.with_suffix(".cold")
    nested_path = directory / "qualification.json"
    if Path(report["nested_report"]) != nested_path:
        raise ValueError("nested report is outside its cold directory")
    nested_raw = ordinary(nested_path)
    if sha(nested_raw) != report["nested_report_sha256"]:
        raise ValueError("nested qualification changed")
    nested = load_json(nested_raw)
    if (nested.get("status") != "SELF_HOSTED_FIXED_CORE_PASS"
            or nested.get("source_manifest") != expected
            or not nested.get("checks") or any(x is not True for x in nested["checks"].values())):
        raise ValueError("complete upstream qualification is missing")
    original, modified = report["generation_sha256"], report["modified_generation_sha256"]
    if (len(original) != 3 or len(set(original)) != 1 or len(modified) != 3
            or modified[0] == modified[1] or modified[1] != modified[2]
            or modified[2] == original[2]):
        raise ValueError("self-compilation or compiler-change controls differ")
    source = directory / "source"
    for name, digest in expected.items():
        if sha(ordinary(source / name)) != digest:
            raise ValueError("cold source export changed: " + name)
    image = directory / "qualification.evidence/B3.image.bin"
    if sha(ordinary(image)) != original[2]:
        raise ValueError("qualified B3 compiler changed")
    if [row["produced_sha256"] for row in nested["generations"]] != original:
        raise ValueError("generation evidence does not agree")
    return source, image, {
        "report": str(path), "report_sha256": sha(raw),
        "nested_report_sha256": sha(nested_raw), "generation_sha256": original,
        "modified_generation_sha256": modified,
        "qualification_wall_limit_seconds": 180,
        "qualification_checks": len(nested["checks"]),
        "cold_checks": len(checks), "cold_status": report["status"],
        "cold_elapsed_ns": report["wall_elapsed_ns"],
    }

def executable_source(composed, entry):
    """Reorder complete function bodies; no host representation lowering."""
    header, body = composed.decode("utf-8").split("\n", 1)
    if not re.fullmatch(r"hia-asm\.v1 hepta\.hia\.program\.v8 [A-Za-z_][A-Za-z_0-9]*", header):
        raise ValueError("expected Core v8 assembly")
    matches = list(re.finditer(r"(?m)^fn ([A-Za-z_][A-Za-z_0-9]*)\(", body))
    names = [m.group(1) for m in matches]
    if (not matches or len(set(names)) != len(names) or names.count(entry) != 1
            or body[:matches[0].start()].strip()):
        raise ValueError("entry or function inventory is ambiguous")
    chunks = [body[m.start():matches[i + 1].start() if i + 1 < len(matches) else len(body)].strip()
              for i, m in enumerate(matches)]
    index = names.index(entry)
    ordered = [chunks[index]] + [chunk for i, chunk in enumerate(chunks) if i != index]
    raw = ("hia-asm.v1 hepta.hia.program.v8 selfhost_exec\n" + "\n".join(ordered) + "\n").encode()
    if len(raw) > 1048576 or len(raw.splitlines()) > 16384 or len(names) > 128:
        raise ValueError("composed filter exceeds unchanged Core budgets")
    return raw

def build(hepta, output, cold_report=None):
    from build import json_bytes, module_inputs, write_new
    identity, expected = checkout_identity(hepta)
    output = output.absolute()
    if output.exists() or output.is_symlink() or output.parent.resolve() != output.parent:
        raise ValueError("output must be a new directory under a nonsymlink parent")
    output.mkdir(mode=0o700, parents=True)
    if cold_report is None:
        cold_report = output / "compiler-cold.json"
        replay = hepta.resolve() / "tools/replay_hia_selfhost_cold.py"
        result = subprocess.run([sys.executable, "-I", "-S", "-B", str(replay),
            "--output", str(cold_report)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=195)
        write_new(output / "cold.stdout.log", result.stdout)
        write_new(output / "cold.stderr.log", result.stderr)
        if result.returncode:
            raise ValueError("upstream cold qualification failed; no filter publication")
    cold_root, compiler, cold = admit_cold(cold_report, expected)
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(cold_root))
    from tools.qualify_hia_selfhost import compile_stage
    from tools.qualify_hia_selfhost_cli import inspect_executable
    source = HIA / "audio/filters.hia"
    composed, inputs = module_inputs(source, HIA)
    rows = []
    for operation in FILTERS:
        name = operation.replace("_", "-")
        raw = executable_source(composed, "pc_filter_" + operation)
        write_new(output / (name + ".source.hia"), raw)
        path, receipt = compile_stage(output, name, compiler, raw, output_extension="")
        inspection = inspect_executable(path.read_bytes())
        if sha(ordinary(compiler)) != cold["generation_sha256"][2]:
            raise ValueError("compiler changed while producing a filter")
        path.chmod(0o700)
        rows.append({"operation": operation, "executable": path.name,
            "source_sha256": sha(raw), "native_compilation": receipt,
            "inspection": inspection, "executed": False})
    if module_inputs(source, HIA) != (composed, inputs):
        raise ValueError("audio source or ABI changed during compilation")
    if checkout_identity(hepta) != (identity, expected):
        raise ValueError("compiler checkout changed during compilation")
    _, _, after = admit_cold(cold_report, expected)
    if after != cold:
        raise ValueError("cold qualification changed during compilation")
    report = {"schema": "pipecat.hia.audio-filters-build.v1", "status": "NATIVE_EMITTED",
        "compiler": identity, "cold": cold, "inputs": inputs, "filters": rows,
        "target": "x86_64-unknown-linux-gnu", "runtime_dependencies": ["Linux kernel"],
        "input_capacity": 1048576, "output_capacity": 1048576,
        "claims": {"HIA_parser_validator_codegen_for_filter": True,
            "hosted_source_composition_and_build_driver": True,
            "C_Rust_or_assembly_carrier_for_filter": False,
            "external_linker_for_filter": False, "runtime_libc": False,
            "runtime_Python": False, "fallback_used": False,
            "filter_execution_qualified": False, "streaming_worker_replaced": False,
            "production_activated": False, "whole_project_rewritten": False}}
    write_new(output / "audio-filters.build.json", json_bytes(report))
    return report

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hepta", type=Path, required=True, help="complete exact pinned Hepta checkout")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cold-report", type=Path,
        help="completed source-bound local cold replay with its full evidence directory")
    args = parser.parse_args()
    report = build(args.hepta, args.output, args.cold_report)
    print(json.dumps({"status": report["status"], "output": str(args.output.absolute()),
        "filters": [x["executable"] for x in report["filters"]],
        "cold_status": report["cold"]["cold_status"]}, sort_keys=True))

if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, AssertionError, subprocess.SubprocessError) as error:
        print("HIA audio filter build refused: " + str(error), file=sys.stderr)
        raise SystemExit(1)
