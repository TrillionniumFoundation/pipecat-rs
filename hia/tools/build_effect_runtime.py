#!/usr/bin/env python3
"""Link one direct-HIA effect owner with its explicit Linux assembly carrier.

This separately reported carrier does not change the compiler import whitelist
or turn the HIA object receipt into a whole-program HIA claim. Build-only tool:
the executable is qualified by test_effect_runtime_native.py.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import shutil
import struct
import subprocess
import sys

HIA = Path(__file__).resolve().parents[1]
MODULE = "runtime/effect_owner"
OWNER = HIA / (MODULE + ".hia")
CARRIER = HIA / "runtime/effect_carrier.S"
_spec = importlib.util.spec_from_file_location("pipecat_effect_hia_builder", HIA / "tools/build.py")
_hia_build = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_hia_build)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def file_hash(path):
    return digest(Path(path).read_bytes())


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def source_hashes():
    paths = [OWNER, OWNER.with_suffix(".abi.json"), CARRIER, Path(__file__).resolve(),
             HIA / "tools/build.py", HIA / "toolchain.lock.json"]
    return {path.relative_to(HIA).as_posix(): file_hash(path) for path in paths}


def elf_inventory(raw):
    """Read ELF tables directly; no nm/readelf subprocess supplies the gate."""
    if len(raw) < 64 or raw[:7] != b"\x7fELF\x02\x01\x01":
        raise ValueError("carrier link requires little-endian ELF64")
    header = struct.unpack_from("<HHIQQQIHHHHHH", raw, 16)
    typ, machine, version, entry, phoff, shoff, flags, ehsize, phsize, phnum, shsize, shnum, shstr = header
    if machine != 62 or version != 1 or ehsize != 64 or shsize != 64:
        raise ValueError("unexpected ELF target/header")
    if shnum == 0 or shoff > len(raw) or shnum > (len(raw) - shoff) // 64:
        raise ValueError("invalid ELF section extent")
    sections = [struct.unpack_from("<IIQQQQIIQQ", raw, shoff + i * 64) for i in range(shnum)]
    undefined, defined = set(), set()
    for section in sections:
        if section[1] not in (2, 11):
            continue
        offset, length, link, stride = section[4], section[5], section[6], section[9]
        if stride != 24 or length % stride or link >= len(sections):
            raise ValueError("invalid ELF symbol table")
        if offset > len(raw) or length > len(raw) - offset:
            raise ValueError("invalid ELF symbol extent")
        strings = sections[link]
        base, extent = strings[4], strings[5]
        if base > len(raw) or extent > len(raw) - base:
            raise ValueError("invalid ELF string extent")
        names = raw[base:base + extent]
        for index in range(length // stride):
            name, info, other, section_index, value, size = struct.unpack_from("<IBBHQQ", raw, offset + index * stride)
            if info >> 4 == 0 or name == 0:
                continue
            if name >= len(names) or b"\0" not in names[name:]:
                raise ValueError("invalid ELF symbol name")
            text = names[name:names.index(b"\0", name)].decode("ascii")
            (undefined if section_index == 0 else defined).add(text)
    interpreter = dynamic = executable_stack = writable_executable_segment = False
    if phnum:
        if phsize != 56 or phoff > len(raw) or phnum > (len(raw) - phoff) // 56:
            raise ValueError("invalid ELF program table")
        for i in range(phnum):
            record = struct.unpack_from("<IIQQQQQQ", raw, phoff + i * 56)
            kind, permissions = record[:2]
            interpreter |= kind == 3
            dynamic |= kind == 2
            executable_stack |= kind == 0x6474E551 and bool(permissions & 1)
            writable_executable_segment |= kind == 1 and permissions & 3 == 3
    return dict(type=typ, machine=machine, entry=entry, undefined=sorted(undefined), defined=sorted(defined),
                interpreter=interpreter, dynamic=dynamic, executable_stack=executable_stack,
                writable_executable_segment=writable_executable_segment)


def checked_owner(native):
    stem = native / MODULE
    receipt_path = stem.with_suffix(".build.json")
    raw = receipt_path.read_bytes()
    receipt = _hia_build.load_json(raw)
    assembled, inputs = _hia_build.module_inputs(OWNER, HIA)
    if (receipt.get("schema") != "pipecat.hia.module-build.v1"
            or receipt.get("status") != "NATIVE_EMITTED" or receipt.get("module") != MODULE
            or receipt.get("source_sha256") != file_hash(OWNER)
            or receipt.get("abi_sha256") != file_hash(OWNER.with_suffix(".abi.json"))
            or receipt.get("inputs") != inputs
            or receipt.get("assembled_source_sha256") != digest(assembled)
            or receipt.get("compiler", {}).get("lock_sha256") != file_hash(HIA / "toolchain.lock.json")):
        raise ValueError("effect owner receipt does not match current pinned inputs")
    artifact = receipt.get("artifacts", {}).get("object")
    if not isinstance(artifact, dict):
        raise ValueError("effect carrier requires an object build; use --kind both or object")
    claims = artifact["claims"]
    if claims.get("direct_machine_code") is not True or any(claims.get(key) is not False for key in
            ("fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used")):
        raise ValueError("effect owner must retain its direct-HIA build claims")
    object_raw = stem.with_suffix(".o").read_bytes()
    if digest(object_raw) != artifact.get("artifact_sha256"):
        raise ValueError("effect owner object does not match its receipt")
    symbols = elf_inventory(object_raw)
    if (symbols["type"] != 1 or symbols["undefined"] != ["abort"]
            or symbols["defined"] != ["pc_effect_owner_init", "pc_effect_owner_step"]):
        raise ValueError("effect owner object imports/exports changed")
    return raw, object_raw, receipt


def tool_identity(name):
    selected = shutil.which(name)
    if selected is None:
        raise ValueError("required native carrier tool is missing: " + name)
    path = Path(selected).resolve(strict=True)
    result = subprocess.run([str(path), "--version"], capture_output=True, text=True, check=True, timeout=10)
    version = result.stdout.splitlines()[0]
    if not version.startswith("GNU "):
        raise ValueError("the carrier qualification requires GNU " + name)
    return dict(path=str(path), sha256=file_hash(path), version=version)


def build(destination, *, native_output=None, hepta=None):
    if (platform.system(), platform.machine(), sys.byteorder) != ("Linux", "x86_64", "little"):
        raise ValueError("effect carrier currently requires Linux x86-64")
    output = Path(destination).absolute()
    if output.exists() or output.is_symlink() or output.is_relative_to(HIA):
        raise ValueError("effect runtime output must be a new directory outside hia/")
    before = source_hashes()
    output.mkdir(parents=True, mode=0o700)
    commands = []
    if native_output is None:
        compiler = hepta or os.environ.get("PIPECAT_HEPTA_ROOT")
        if not compiler:
            raise ValueError("set PIPECAT_HEPTA_ROOT or supply --hepta")
        native = output / "native"
        command = [sys.executable, "-I", "-B", str(HIA / "tools/build.py"),
                   "--hepta", str(Path(compiler).resolve()), "--module", MODULE,
                   "--kind", "both", "--output", str(native), "--jobs", "1"]
        result = subprocess.run(command, capture_output=True, text=True, timeout=360)
        commands.append(dict(argv=command, returncode=result.returncode,
                             stdout=result.stdout, stderr=result.stderr))
        if result.returncode:
            raise ValueError("direct-HIA owner build failed: " + result.stderr + result.stdout)
    else:
        native = Path(native_output).resolve(strict=True)
    owner_raw, object_raw, owner_receipt = checked_owner(native)
    (output / "owner.build.json").write_bytes(owner_raw)
    (output / "effect_owner.o").write_bytes(object_raw)
    carrier_source = CARRIER.read_bytes()
    (output / "effect_carrier.S").write_bytes(carrier_source)
    assembler, linker = tool_identity("as"), tool_identity("ld")
    executable = output / "effect-runtime"
    for command in (
        [assembler["path"], "--64", "--fatal-warnings", str(output / "effect_carrier.S"),
         "-o", str(output / "effect_carrier.o")],
        [linker["path"], "-m", "elf_x86_64", "-static", "-e", "_start", "--no-undefined",
         "--fatal-warnings", "-z", "noexecstack", "-z", "relro", "-z", "now", "--build-id=none",
         str(output / "effect_carrier.o"), str(output / "effect_owner.o"), "-o", str(executable)],
    ):
        result = subprocess.run(command, capture_output=True, text=True, timeout=60)
        commands.append(dict(argv=command, returncode=result.returncode,
                             stdout=result.stdout, stderr=result.stderr))
        if result.returncode:
            raise ValueError("native carrier link failed: " + result.stderr)
    inventory = elf_inventory(executable.read_bytes())
    if (inventory["type"] != 2 or inventory["entry"] == 0 or inventory["undefined"]
            or inventory["interpreter"] or inventory["dynamic"] or inventory["executable_stack"]
            or inventory["writable_executable_segment"]):
        raise ValueError("standalone carrier ELF did not pass the native import/segment gate")
    if source_hashes() != before:
        raise ValueError("runtime source changed during carrier build")
    # Re-read prebuilt object and source bindings after linking as well.
    checked_again = checked_owner(native)
    if checked_again[:2] != (owner_raw, object_raw):
        raise ValueError("effect owner input changed during carrier build")
    if file_hash(assembler["path"]) != assembler["sha256"] or file_hash(linker["path"]) != linker["sha256"]:
        raise ValueError("assembler or linker changed during carrier build")
    report = dict(
        schema="pipecat.hia.effect-runtime-build.v1", status="NATIVE_LINKED_NOT_EXECUTED",
        source_files=before, native_output=str(native), executable=str(executable),
        executable_sha256=file_hash(executable), executable_inventory=inventory,
        owner_receipt_sha256=digest(owner_raw), owner_object_sha256=digest(object_raw),
        compiler=owner_receipt["compiler"], owner_module=MODULE,
        carrier_source_sha256=digest(carrier_source), carrier_object_sha256=file_hash(output / "effect_carrier.o"),
        assembler=assembler, linker=linker, commands=commands,
        claims=dict(owner_direct_hia_machine_code=True, owner_assembler_used=False,
                    carrier_assembly_used=True, external_linker_used=True,
                    c_or_rust_runtime_used=False, host_callbacks_used=False,
                    dynamic_runtime_imports=False, hosted_build_driver=True,
                    executable_qualified=False, whole_program_hia=False,
                    complete_effect_runtime=False, production_routes_replaced=False,
                    whole_project_rewritten=False),
    )
    write_json(output / "effect-runtime.build.json", report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--native-output", type=Path, help="source-bound prebuilt tree containing owner .o")
    parser.add_argument("--hepta", type=Path, default=os.environ.get("PIPECAT_HEPTA_ROOT"))
    args = parser.parse_args()
    report = build(args.output, native_output=args.native_output, hepta=args.hepta)
    print(json.dumps({key: report[key] for key in ("status", "executable", "executable_sha256")}))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        print("effect runtime build refused: " + str(error), file=sys.stderr)
        raise SystemExit(1)

