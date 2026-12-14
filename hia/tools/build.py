#!/usr/bin/env python3
"""Build pinned HIA v8 source into Linux x86-64 objects and shared libraries.

Python owns this build driver. Emitted modules contain native HIA machine code.
Build success does not claim execution, production adoption, or a complete port.
The source export pin deliberately does not claim a complete upstream checkout.
"""
from __future__ import annotations
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import stat
import subprocess
import sys

HERE = Path(__file__).resolve().parent
HIA_ROOT = HERE.parent
LOCK_PATH = HIA_ROOT / "toolchain.lock.json"
NAME = re.compile(r"[A-Za-z_][A-Za-z_0-9]{0,127}\Z")


def sha256(raw):
    return hashlib.sha256(raw).hexdigest()


def json_bytes(value):
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def unique_keys(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate JSON key: " + key)
        value[key] = item
    return value


def load_json(raw):
    return json.loads(raw, object_pairs_hook=unique_keys)


def write_new(path, raw, mode=0o600):
    with path.open("xb") as stream:
        stream.write(raw)
    path.chmod(mode)


def check_toolchain(root, lock_path=LOCK_PATH):
    """Verify compiler source bytes and modes, including ordinary full clones.

    Additional upstream development tools may coexist. The direct compiler
    package and its named resource dependencies remain exactly pinned.
    """
    if sys.version_info < (3, 11):
        raise ValueError("Python 3.11 or newer is required")
    if (platform.system(), platform.machine(), sys.byteorder) != ("Linux", "x86_64", "little"):
        raise ValueError("the pinned backend requires Linux x86-64 little endian")
    selected = sorted(k for k, v in os.environ.items() if k.startswith("HEPTA_HIA_") and v)
    if selected:
        raise ValueError("direct build refuses environment-selected HIA owners: " + ", ".join(selected))
    root = Path(root).resolve(strict=True)
    lock_raw = lock_path.read_bytes()
    lock = load_json(lock_raw)
    if lock.get("schema") != "pipecat.hia.toolchain.v1":
        raise ValueError("unknown toolchain lock schema")
    records = lock.get("source_files")
    if not isinstance(records, dict) or len(records) != lock.get("source_file_count"):
        raise ValueError("invalid compiler source manifest")
    inventory = []
    total = 0
    for relative, record in sorted(records.items()):
        if Path(relative).is_absolute() or ".." in Path(relative).parts:
            raise ValueError("invalid compiler source path")
        path = root / relative
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or path.resolve() != path:
            raise ValueError("compiler source must be an ordinary unsymlinked file: " + relative)
        raw = path.read_bytes()
        oid = hashlib.sha1(b"blob " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
        if (sha256(raw) != record["sha256"] or oid != record["git_blob"]
                or bool(info.st_mode & 0o111) != (record["mode"] == "100755")):
            raise ValueError("compiler source bytes or mode changed: " + relative)
        inventory.append([relative, record["mode"], sha256(raw)])
        total += len(raw)
    for package in ("hepta",):
        for path in (root / package).rglob("*.py"):
            if path.relative_to(root).as_posix() not in records:
                raise ValueError("untracked compiler Python source: " + str(path))
    return dict(commit=lock["commit"], tree=lock["tree"],
                source_profile=lock["source_profile"],
                source_inventory_sha256=sha256(json.dumps(inventory, separators=(",", ":")).encode()),
                source_file_count=len(inventory), source_byte_count=total,
                lock_sha256=sha256(lock_raw), target=lock["target"],
                complete_upstream_checkout=False)


def abi_contract(source):
    path = source.with_suffix(".abi.json")
    if not path.exists():
        return dict(schema="pipecat.hia.abi.v1", borrowed_exports=[]), None
    if path.is_symlink():
        raise ValueError("ABI contracts cannot be symbolic links")
    raw = path.read_bytes()
    contract = load_json(raw)
    if not isinstance(contract, dict) or contract.get("schema") != "pipecat.hia.abi.v1":
        raise ValueError("unknown ABI contract: " + str(path))
    entries = contract.get("borrowed_exports", [])
    if not isinstance(entries, list) or len(entries) > 128:
        raise ValueError("borrowed_exports must be a list of at most 128 entries")
    names = set()
    for entry in entries:
        if (not isinstance(entry, dict) or set(entry) != {"name", "max_extent"}
                or not isinstance(entry["name"], str) or not NAME.fullmatch(entry["name"])
                or type(entry["max_extent"]) is not int or not 1 <= entry["max_extent"] <= 1048576
                or entry["name"] in names):
            raise ValueError("invalid borrowed export contract: " + str(path))
        names.add(entry["name"])
    expected = contract.get("expected_exports")
    if (expected is not None and (not isinstance(expected, list)
            or any(not isinstance(x, str) or not NAME.fullmatch(x) for x in expected)
            or len(set(expected)) != len(expected))):
        raise ValueError("invalid expected_exports: " + str(path))
    return contract, raw


def source_modules(source_root, selected):
    root = source_root.resolve(strict=True)
    found = {}
    for path in sorted(root.rglob("*")):
        if path.suffix not in (".hia", ".hepta") or not path.is_file():
            continue
        if path.is_symlink() or path.resolve() != path:
            raise ValueError("HIA sources cannot be symbolic links")
        name = path.relative_to(root).with_suffix("").as_posix()
        if any(not NAME.fullmatch(part) for part in Path(name).parts):
            raise ValueError("module path components must be identifiers: " + name)
        if name in found:
            raise ValueError("duplicate module name across source suffixes: " + name)
        found[name] = path
    missing = set(selected) - found.keys()
    if missing:
        raise ValueError("selected modules do not exist: " + ", ".join(sorted(missing)))
    result = [(name, path) for name, path in found.items() if not selected or name in selected]
    if not result:
        raise ValueError("no HIA source modules selected")
    return result


def module_inputs(source, source_root):
    """Compose explicit HIA dependencies and bind every source/ABI byte.

    Dependencies contribute HIA function bodies, never host calls. The entry
    module's ABI selects the borrowed exports of the resulting closed program.
    """
    root = Path(source_root).resolve(strict=True)
    records, bodies, visiting, visited = [], [], set(), set()

    def visit(path):
        path = Path(path)
        if path.is_symlink() or path.resolve() != path or not path.is_relative_to(root):
            raise ValueError("dependency must be an ordinary source under source-root")
        name = path.relative_to(root).with_suffix("").as_posix()
        if any(not NAME.fullmatch(part) for part in Path(name).parts):
            raise ValueError("invalid module dependency name: " + name)
        if name in visiting:
            raise ValueError("cyclic HIA source dependency: " + name)
        if name in visited:
            return
        if len(visiting) >= 32 or len(visited) >= 128:
            raise ValueError("HIA source dependency graph exceeds limit")
        visiting.add(name)
        raw = path.read_bytes()
        contract, abi_raw = abi_contract(path)
        deps = contract.get("dependencies", [])
        if (not isinstance(deps, list) or len(deps) > 32
                or any(not isinstance(dep, str) for dep in deps)
                or len(set(deps)) != len(deps)):
            raise ValueError("dependencies must be a unique bounded list")
        for dep in deps:
            if (Path(dep).is_absolute() or not dep or
                    any(not NAME.fullmatch(part) for part in dep.split("/"))):
                raise ValueError("invalid module dependency: " + dep)
            candidates = [root / (dep + suffix) for suffix in (".hia", ".hepta")]
            found = [candidate for candidate in candidates if candidate.is_file()]
            if len(found) != 1:
                raise ValueError("dependency must identify exactly one source: " + dep)
            visit(found[0])
        rows = raw.decode("utf-8").splitlines()
        first = next((i for i, row in enumerate(rows) if row.strip()), None)
        if (first is None or re.fullmatch(
                r"hia-asm\.v1 hepta\.hia\.program\.v8 [A-Za-z_][A-Za-z_0-9]*",
                rows[first].strip()) is None):
            raise ValueError("dependency requires HIA Core v8: " + name)
        if any(row.strip().startswith("exports(") for row in rows[first + 1:]):
            raise ValueError("dependency composition uses ABI manifests")
        records.append(dict(module=name, source_sha256=sha256(raw),
                            abi_sha256=None if abi_raw is None else sha256(abi_raw)))
        bodies.append((rows[first], "\n".join(rows[first + 1:])))
        visiting.remove(name)
        visited.add(name)

    source = Path(source).absolute()
    visit(source)
    combined = (source.read_bytes() if len(records) == 1 else
                (bodies[-1][0] + "\n" + "\n".join(body for _, body in bodies) + "\n").encode())
    if len(combined) > 1048576 or len(combined.splitlines()) > 16384:
        raise ValueError("combined HIA source exceeds assembly budget")
    return combined, records


def build_one(request):
    root, lock = Path(request["hepta"]), Path(request["lock"])
    identity = check_toolchain(root, lock)
    if identity != request["compiler"]:
        raise ValueError("compiler changed after build planning")
    source = Path(request["source"])
    raw = source.read_bytes()
    contract, abi_raw = abi_contract(source)
    assembled, inputs = module_inputs(source, request["source_root"])
    if (sha256(raw) != request["source_sha256"]
            or (None if abi_raw is None else sha256(abi_raw)) != request["abi_sha256"]
            or inputs != request["inputs"]
            or sha256(assembled) != request["assembled_source_sha256"]):
        raise ValueError("source or ABI changed after build planning")
    sys.dont_write_bytecode = True
    sys.pycache_prefix = str(Path(request["output_stem"]).parent / ".unused-pycache")
    sys.path.insert(0, str(root))
    from hepta.hia_agent_assembly import assemble_program
    from hepta.hia_program_native import emit_program_machine, compile_program_machine
    program = assemble_program(assembled)
    document = program.as_dict()
    if document["schema"] != "hepta.hia.program.v8":
        raise ValueError("project modules must use primitive HIA Core v8")
    borrowed = tuple((x["name"], x["max_extent"]) for x in contract.get("borrowed_exports", []))
    machine = emit_program_machine(program, foreign_buffer_exports=borrowed)
    expected = contract.get("expected_exports")
    if expected is not None and sorted(expected) != sorted(machine.exports):
        raise ValueError("emitted symbols differ from expected_exports")
    stem = Path(request["output_stem"])
    stem.parent.mkdir(parents=True, exist_ok=True)
    artifacts, commands = {}, []
    for kind in (("object", "shared") if request["kind"] == "both" else (request["kind"],)):
        output = stem.with_suffix(".o" if kind == "object" else ".so")
        receipt = compile_program_machine(machine, program=program, output=output, kind=kind,
                                          linker=request["linker"], command_log=commands)
        claims = receipt["claims"]
        if (claims["direct_machine_code"] is not True or claims["fallback_used"] is not False
                or claims["c_codegen_used"] or claims["rust_codegen_used"]
                or claims["llvm_codegen_used"] or claims["assembler_used"]):
            raise ValueError("artifact did not use the direct HIA backend")
        if sha256(output.read_bytes()) != receipt["artifact_sha256"]:
            raise ValueError("artifact readback differs")
        artifacts[kind] = receipt
    if (check_toolchain(root, lock) != identity or source.read_bytes() != raw
            or abi_contract(source)[1] != abi_raw
            or module_inputs(source, request["source_root"]) != (assembled, inputs)):
        raise ValueError("compiler or module input changed during build")
    write_new(stem.with_suffix(".source.hia"), assembled)
    write_new(stem.with_suffix(".core.json"), program.canonical_bytes + b"\n")
    if abi_raw is not None:
        write_new(stem.with_suffix(".abi.json"), abi_raw)
    report = dict(schema="pipecat.hia.module-build.v1", status="NATIVE_EMITTED",
                  module=request["module"], source=str(source), source_sha256=sha256(raw),
                  inputs=inputs, assembled_source_sha256=sha256(assembled),
                  core_sha256=program.sha256, abi_sha256=request["abi_sha256"], compiler=identity,
                  exports=sorted(machine.exports), borrowed_exports=[list(x) for x in borrowed],
                  signatures={fn["name"]: {"params": [p["type"] for p in fn["params"]],
                              "returns": fn["returns"], "borrowed": fn["name"] in dict(borrowed)}
                              for fn in document["functions"] if fn["name"] in machine.exports},
                  functions=len(document["functions"]),
                  operations=sum(len(b["ops"]) for fn in document["functions"] for b in fn["blocks"]),
                  artifacts=artifacts, commands=commands, hosted_build_driver=True,
                  self_hosted=False, module_executed=False, production_routes_replaced=False)
    write_new(stem.with_suffix(".build.json"), json_bytes(report))
    return report


def run_worker(request_path):
    request = load_json(request_path.read_bytes())
    result = subprocess.run(
        [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "_worker", str(request_path)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=300)
    stem = Path(request["output_stem"])
    write_new(stem.with_suffix(".stdout.log"), result.stdout)
    write_new(stem.with_suffix(".stderr.log"), result.stderr)
    if result.returncode:
        return dict(module=request["module"], status="FAILED", returncode=result.returncode,
                    stderr=result.stderr.decode("utf-8", errors="replace")[-4000:])
    return load_json(stem.with_suffix(".build.json").read_bytes())


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "_worker":
        report = build_one(load_json(Path(sys.argv[2]).read_bytes()))
        print(json.dumps(dict(module=report["module"], status=report["status"], exports=report["exports"]), sort_keys=True))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hepta", type=Path, default=os.environ.get("PIPECAT_HEPTA_ROOT"),
                        help="exact pinned compiler root; also PIPECAT_HEPTA_ROOT")
    parser.add_argument("--source-root", type=Path, default=HIA_ROOT)
    parser.add_argument("--output", type=Path, required=True, help="new output directory; never overwritten")
    parser.add_argument("--module", action="append", default=[], help="relative module name without suffix; repeatable")
    parser.add_argument("--kind", choices=("both", "object", "shared"), default="both")
    parser.add_argument("--linker", default="ld", help="link generated object only; no C compilation")
    parser.add_argument("--jobs", type=int, default=min(4, os.cpu_count() or 1))
    args = parser.parse_args()
    if not args.hepta:
        parser.error("set PIPECAT_HEPTA_ROOT or provide --hepta")
    if not 1 <= args.jobs <= 32:
        parser.error("--jobs must be between 1 and 32")
    compiler = check_toolchain(args.hepta)
    modules = source_modules(args.source_root, args.module)
    output = args.output.absolute()
    if output.exists() or output.is_symlink():
        raise ValueError("--output must be a new directory")
    output.mkdir(parents=True, mode=0o700)
    requests = []
    for name, source in modules:
        raw = source.read_bytes()
        _, abi_raw = abi_contract(source)
        assembled, inputs = module_inputs(source, args.source_root)
        stem = output / name
        stem.parent.mkdir(parents=True, exist_ok=True)
        request = dict(module=name, source=str(source), source_sha256=sha256(raw),
                       source_root=str(args.source_root.resolve()), inputs=inputs,
                       assembled_source_sha256=sha256(assembled),
                       abi_sha256=None if abi_raw is None else sha256(abi_raw), compiler=compiler,
                       hepta=str(args.hepta.resolve()), lock=str(LOCK_PATH),
                       output_stem=str(stem), kind=args.kind, linker=args.linker)
        path = stem.with_suffix(".request.json")
        write_new(path, json_bytes(request))
        requests.append(path)
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        reports = list(pool.map(run_worker, requests))
    success = all(row["status"] == "NATIVE_EMITTED" for row in reports)
    if check_toolchain(args.hepta) != compiler:
        raise ValueError("compiler changed before completion")
    summary = dict(schema="pipecat.hia.build.v1", status="PASS" if success else "FAIL",
                   compiler=compiler, modules=reports, selected_module_count=len(reports),
                   hosted_build_driver=True, self_hosted=False, programs_executed=False,
                   production_routes_replaced=False, whole_project_rewritten=False)
    write_new(output / "build.json", json_bytes(summary))
    print(json.dumps(dict(status=summary["status"], output=str(output),
                         modules=[dict(module=x["module"], status=x["status"]) for x in reports]), sort_keys=True))
    for row in reports:
        if row["status"] == "FAILED":
            print(row["module"] + ": " + row["stderr"], file=sys.stderr)
    return 0 if success else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        print("HIA build refused: " + str(error), file=sys.stderr)
        raise SystemExit(1)
