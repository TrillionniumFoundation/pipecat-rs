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
import importlib.util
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
CLOSED_CORE_PROFILE = "bedrock_prepare_v1"
CLOSED_CORE_ENTRY = "services/bedrock_prepare"
CLOSED_CORE_PLAN = CLOSED_CORE_ENTRY + ".inputs.json"
CLOSED_CORE_UNITS = ("services/bedrock_admission", "services/bedrock_body", "protocol/value_json")
CLOSED_CORE_AUTHORS = (
    "services/generate_bedrock_prepare.py", "services/bedrock_prepare_constants.py",
    "services/generate_bedrock_admission.py", "services/generate_completion_request_json.py",
    "services/generate_context_value.py", "services/generate_completion_request_value.py",
    "protocol/generate_json_normalize.py", "protocol/generate_json_number_format.py",
)
CLOSED_CORE_IMPORT_ORDER = (
    "generate_json_number_format", "generate_json_normalize", "generate_completion_request_json",
    "generate_bedrock_admission", "generate_context_value", "generate_completion_request_value",
    "bedrock_prepare_constants", "generate_bedrock_prepare",
)
JSON_CORE_PROFILE = "bedrock_prepare_json_v1"
JSON_CORE_ENTRY = "services/bedrock_prepare_json"
JSON_CORE_PLAN = JSON_CORE_ENTRY + ".inputs.json"
JSON_CORE_AUTHOR = "services/generate_bedrock_prepare_json.py"
TTS_CORE_PROFILE = "tts_alignment_aggregate_v1"
TTS_CORE_ENTRY = "text/tts_alignment_aggregate"
TTS_CORE_PLAN = TTS_CORE_ENTRY + ".inputs.json"
TTS_CORE_UNITS = ("protocol/utf8", "text/word_completion_bank",
                  "numeric/float64_ops", "text/tts_alignment_frames")
TTS_CORE_AUTHORS = (
    "text/tts_alignment_aggregate_composition.py", "text/generate_tts_alignment_aggregate.py",
    "text/tts_alignment_aggregate_core.py", "text/tts_alignment_aggregate_layout.py",
    "text/tts_alignment_frames_layout.py", "text/generate_word_completion.py",
    "text/generate_segment_map.py", "protocol/generate_json_number_format.py",
    "text/segment_map_core.py", "text/word_completion_bank_core.py",
)
TTS_CORE_COMPOSER = "tts_alignment_aggregate_composition"
TTS_CORE_EXPORTS = tuple("pc_tts_alignment_aggregate_" + name
                        for name in ("new", "step", "snapshot", "clear")) + (
    "pc_tts_frame_identity_init", "pc_tts_frame_identity_validate")


SEQUENCER_CORE_PROFILE = "aggregated_sequencer_v1"
SEQUENCER_CORE_ENTRY = "text/aggregated_sequencer"
SEQUENCER_CORE_PLAN = SEQUENCER_CORE_ENTRY + ".inputs.json"
SEQUENCER_CORE_UNITS = ("protocol/utf8", "text/word_completion_bank", "text/tts_frame_identity")
SEQUENCER_CORE_AUTHORS = (
    "text/aggregated_sequencer_composition.py", "text/generate_aggregated_sequencer.py",
    "text/aggregated_sequencer_core.py", "text/aggregated_sequencer_layout.py",
    "text/generate_word_completion.py", "text/generate_segment_map.py",
    "protocol/generate_json_number_format.py", "text/segment_map_core.py",
    "text/word_completion_bank_core.py",
)
SEQUENCER_CORE_COMPOSER = "aggregated_sequencer_composition"
SEQUENCER_CORE_EXPORTS = tuple("pc_aggregated_sequencer_" + name
    for name in ("new", "step", "snapshot", "clear")) + (
    "pc_tts_frame_identity_init", "pc_tts_frame_identity_validate")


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


def _assembly_inputs(source, source_root):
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
        if "core_composition" in contract or name in (CLOSED_CORE_ENTRY, JSON_CORE_ENTRY, TTS_CORE_ENTRY, SEQUENCER_CORE_ENTRY):
            raise ValueError("checked Core composition cannot be an assembly dependency: " + name)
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


def _composition_file(root, relative):
    path = root / relative
    if (path.is_symlink() or path.resolve() != path or not path.is_relative_to(root)
            or not stat.S_ISREG(path.lstat().st_mode)):
        raise ValueError("composition input must be an ordinary local file: " + relative)
    return path.read_bytes()


def _composition_inputs(source, root, contract):
    """Bind one explicit recipe without importing a compiler or running authors.

    The returned bytes are canonical composition material, not assembly text.
    Every actual source/ABI/author byte and the complete plan are bound. The
    worker separately regenerates and checks the recipe through the pinned
    parser, whole-Core verifier, and public checked-patch API.
    """
    if (contract.get("core_composition") != CLOSED_CORE_PROFILE
            or source != root / (CLOSED_CORE_ENTRY + ".hia")
            or contract.get("dependencies", []) != []):
        raise ValueError("unknown or misplaced checked Core composition profile")
    raw = _composition_file(root, CLOSED_CORE_PLAN)
    if len(raw) > 1048576:
        raise ValueError("composition plan exceeds 1 MiB")
    plan = load_json(raw)
    if (not isinstance(plan, dict) or json_bytes(plan) != raw
            or plan.get("schema") != "pipecat.hia.checked-core-composition.v1"
            or plan.get("profile") != CLOSED_CORE_PROFILE
            or plan.get("base_unit") != CLOSED_CORE_UNITS[0]
            or plan.get("exports") != ["pc_bedrock_prepare_size", "pc_bedrock_prepare_write"]):
        raise ValueError("invalid canonical checked Core composition plan")
    units = plan.get("source_units")
    if (not isinstance(units, list) or len(units) != len(CLOSED_CORE_UNITS)
            or any(not isinstance(unit, dict) for unit in units)
            or [unit.get("module") for unit in units] != list(CLOSED_CORE_UNITS)):
        raise ValueError("composition requires its three original closed units")
    expected = {}
    for name, unit in zip(CLOSED_CORE_UNITS, units, strict=True):
        _, records = _assembly_inputs(root / (name + ".hia"), root)
        if unit.get("inputs") != records:
            raise ValueError("composition source unit identity changed: " + name)
        for record in records:
            previous = expected.setdefault(record["module"], record)
            if previous != record:
                raise ValueError("composition source changed between units")
    entry_raw = _composition_file(root, CLOSED_CORE_ENTRY + ".hia")
    entry_abi = _composition_file(root, CLOSED_CORE_ENTRY + ".abi.json")
    expected[CLOSED_CORE_ENTRY] = dict(module=CLOSED_CORE_ENTRY,
                                       source_sha256=sha256(entry_raw), abi_sha256=sha256(entry_abi))
    for name in expected:
        alternative = root / (name + ".hepta")
        if alternative.exists() or alternative.is_symlink():
            raise ValueError("composition module has an ambiguous source suffix: " + name)
    source_inputs = list(expected.values())
    for name in CLOSED_CORE_AUTHORS:
        for directory in ("services", "protocol"):
            other = root / directory / Path(name).name
            if other != root / name and (other.exists() or other.is_symlink()):
                raise ValueError("ambiguous composition author module: " + name)
    authors = [dict(path=name, sha256=sha256(_composition_file(root, name)))
               for name in CLOSED_CORE_AUTHORS]
    if (plan.get("source_inputs") != source_inputs or plan.get("generator_inputs") != authors
            or plan.get("source_sha256") != sha256(entry_raw)):
        raise ValueError("composition manifest does not match all current source and author bytes")
    records = source_inputs + [dict(path=item["path"], sha256=item["sha256"], kind="composition-author")
                               for item in authors]
    records.append(dict(path=CLOSED_CORE_PLAN, sha256=sha256(raw), kind="composition-plan"))
    return raw, records


def module_inputs(source, source_root):
    """Return exact assembly or explicitly identified checked-composition input.

    This path is filesystem-only, including when used by the prebuilt loader
    without a compiler checkout. Ordinary modules retain their assembly limits.
    A failed ordinary build never opts into checked Core composition implicitly.
    """
    root = Path(source_root).resolve(strict=True)
    source = Path(source).absolute()
    contract, _ = abi_contract(source)
    if "core_composition" in contract:
        if contract["core_composition"] == SEQUENCER_CORE_PROFILE:
            return _sequencer_composition_inputs(source, root, contract)
        if contract["core_composition"] == TTS_CORE_PROFILE:
            return _tts_composition_inputs(source, root, contract)
        if contract["core_composition"] == JSON_CORE_PROFILE:
            return _json_composition_inputs(source, root, contract)
        return _composition_inputs(source, root, contract)
    if source.with_suffix("") in (root / CLOSED_CORE_ENTRY, root / JSON_CORE_ENTRY, root / TTS_CORE_ENTRY, root / SEQUENCER_CORE_ENTRY):
        raise ValueError("the checked Core entry requires its explicit composition profile")
    return _assembly_inputs(source, root)


def _json_composition_inputs(source, root, contract):
    """Bind the raw JSON driver and the complete source-bound base recipe.

    The base is checked from its actual sources here. A recorded base hash or a
    prebuilt Core file cannot replace those inputs, even in compiler-free loads.
    """
    if (contract.get("core_composition") != JSON_CORE_PROFILE
            or source != root / (JSON_CORE_ENTRY + ".hia")
            or contract.get("dependencies", []) != []):
        raise ValueError("unknown or misplaced raw JSON Core composition profile")
    base_source = root / (CLOSED_CORE_ENTRY + ".hia")
    base_contract, _ = abi_contract(base_source)
    base_material, base_inputs = _composition_inputs(base_source, root, base_contract)
    raw = _composition_file(root, JSON_CORE_PLAN)
    if len(raw) > 1048576:
        raise ValueError("composition plan exceeds 1 MiB")
    plan = load_json(raw)
    if (not isinstance(plan, dict) or json_bytes(plan) != raw
            or plan.get("schema") != "pipecat.hia.checked-core-composition.v1"
            or plan.get("profile") != JSON_CORE_PROFILE
            or plan.get("base_unit") != CLOSED_CORE_ENTRY
            or plan.get("exports") != ["pc_bedrock_prepare_json_size", "pc_bedrock_prepare_json_write"]):
        raise ValueError("invalid canonical raw JSON Core composition plan")
    base = load_json(base_material)
    expected_base = dict(profile=CLOSED_CORE_PROFILE, module=CLOSED_CORE_ENTRY,
                         plan=CLOSED_CORE_PLAN, material_sha256=sha256(base_material), inputs=base_inputs)
    if (plan.get("base_composition") != expected_base
            or plan.get("source_units") != base["source_units"]):
        raise ValueError("raw JSON composition base identity changed")
    entry_raw = _composition_file(root, JSON_CORE_ENTRY + ".hia")
    entry_abi = _composition_file(root, JSON_CORE_ENTRY + ".abi.json")
    alternative = root / (JSON_CORE_ENTRY + ".hepta")
    if alternative.exists() or alternative.is_symlink():
        raise ValueError("composition module has an ambiguous source suffix: " + JSON_CORE_ENTRY)
    for directory in ("services", "protocol"):
        other = root / directory / Path(JSON_CORE_AUTHOR).name
        if other != root / JSON_CORE_AUTHOR and (other.exists() or other.is_symlink()):
            raise ValueError("ambiguous composition author module: " + JSON_CORE_AUTHOR)
    entry = dict(module=JSON_CORE_ENTRY, source_sha256=sha256(entry_raw), abi_sha256=sha256(entry_abi))
    author = dict(path=JSON_CORE_AUTHOR, sha256=sha256(_composition_file(root, JSON_CORE_AUTHOR)))
    if (plan.get("source_inputs") != base["source_inputs"] + [entry]
            or plan.get("generator_inputs") != base["generator_inputs"] + [author]
            or plan.get("source_sha256") != sha256(entry_raw)):
        raise ValueError("raw JSON composition manifest does not match current source and author bytes")
    records = base_inputs + [entry, dict(**author, kind="composition-author"),
                             dict(path=JSON_CORE_PLAN, sha256=sha256(raw), kind="composition-plan")]
    return raw, records


def _tts_composition_inputs(source, root, contract):
    """Bind one fixed TTS recipe without running an author or compiler.

    The component closures retain ordinary assembly admission. Only the named
    entry may use the public checked-Core composition; every source, ABI,
    generation helper and the complete plan remains an artifact input.
    """
    if (contract.get("core_composition") != TTS_CORE_PROFILE
            or source != root / (TTS_CORE_ENTRY + ".hia")
            or contract.get("dependencies", []) != []):
        raise ValueError("unknown or misplaced TTS Core composition profile")
    raw = _composition_file(root, TTS_CORE_PLAN)
    if len(raw) > 1048576:
        raise ValueError("composition plan exceeds 1 MiB")
    plan = load_json(raw)
    if (not isinstance(plan, dict) or json_bytes(plan) != raw
            or plan.get("schema") != "pipecat.hia.checked-core-composition.v1"
            or plan.get("profile") != TTS_CORE_PROFILE
            or plan.get("base_unit") != TTS_CORE_UNITS[0]
            or plan.get("exports") != list(TTS_CORE_EXPORTS)):
        raise ValueError("invalid canonical TTS Core composition plan")
    units = plan.get("source_units")
    if (not isinstance(units, list) or len(units) != len(TTS_CORE_UNITS)
            or any(not isinstance(unit, dict) for unit in units)
            or [unit.get("module") for unit in units] != list(TTS_CORE_UNITS)):
        raise ValueError("TTS composition requires its four fixed closed units")
    expected = {}
    header = b"hia-asm.v1 hepta.hia.program.v8 pipecat_tts_alignment_aggregate\n"
    for name, unit in zip(TTS_CORE_UNITS, units, strict=True):
        _, records = _assembly_inputs(root / (name + ".hia"), root)
        bodies = []
        for record in records:
            previous = expected.setdefault(record["module"], record)
            if previous != record:
                raise ValueError("TTS input changed between closed units")
            body = _composition_file(root, record["module"] + ".hia")
            bodies.append(body.split(b"\n", 1)[1])
        unit_source = header + b"".join(bodies)
        if (len(unit_source) > 1048576 or len(unit_source.split(b"\n")) > 16384
                or unit != dict(module=name, inputs=records, source_sha256=sha256(unit_source),
                                source_bytes=len(unit_source), source_lines=len(unit_source.splitlines()))):
            raise ValueError("TTS closed unit identity or source budget changed: " + name)
    entry_raw = _composition_file(root, TTS_CORE_ENTRY + ".hia")
    entry_abi = _composition_file(root, TTS_CORE_ENTRY + ".abi.json")
    if len(entry_raw) > 1048576 or len(entry_raw.split(b"\n")) > 16384:
        raise ValueError("TTS entry exceeds unchanged assembly budget")
    expected[TTS_CORE_ENTRY] = dict(module=TTS_CORE_ENTRY, source_sha256=sha256(entry_raw),
                                    abi_sha256=sha256(entry_abi))
    for name in expected:
        other = root / (name + ".hepta")
        if other.exists() or other.is_symlink():
            raise ValueError("TTS module has an ambiguous source suffix: " + name)
    for name in TTS_CORE_AUTHORS:
        for directory in ("text", "services", "protocol"):
            other = root / directory / Path(name).name
            if other != root / name and (other.exists() or other.is_symlink()):
                raise ValueError("ambiguous TTS composition author: " + name)
    authors = [dict(path=name, sha256=sha256(_composition_file(root, name)))
               for name in TTS_CORE_AUTHORS]
    driver = dict(module=TTS_CORE_ENTRY, source_sha256=sha256(entry_raw),
                  source_bytes=len(entry_raw), source_lines=len(entry_raw.splitlines()))
    if (plan.get("source_inputs") != list(expected.values())
            or plan.get("generator_inputs") != authors or plan.get("driver") != driver
            or plan.get("source_sha256") != sha256(entry_raw)):
        raise ValueError("TTS plan does not bind all current source and author bytes")
    records = list(expected.values()) + [dict(**row, kind="composition-author") for row in authors]
    records.append(dict(path=TTS_CORE_PLAN, sha256=sha256(raw), kind="composition-plan"))
    return raw, records


def _load_tts_composition_author(source_root, inputs):
    """Execute the single fixed composer; the other bound authors stay data."""
    authors = [row for row in inputs if row.get("kind") == "composition-author"]
    if [row.get("path") for row in authors] != list(TTS_CORE_AUTHORS):
        raise ValueError("incomplete fixed TTS author inventory")
    for row in authors:
        if sha256(_composition_file(source_root, row["path"])) != row.get("sha256"):
            raise ValueError("TTS author changed before composition: " + row["path"])
    name = TTS_CORE_COMPOSER
    if name in sys.modules:
        raise ValueError("TTS composer was imported before its source binding")
    path = source_root / TTS_CORE_AUTHORS[0]
    raw = _composition_file(source_root, TTS_CORE_AUTHORS[0])
    if sha256(raw) != authors[0]["sha256"]:
        raise ValueError("TTS composer changed before execution")
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), module.__dict__)
    if (sys.modules.get(name) is not module or module.__spec__.origin != str(path)
            or module.__file__ != str(path)):
        raise ValueError("TTS composer module identity changed")
    return module


def _sequencer_composition_inputs(source, root, contract):
    """Bind one fixed aggregate sequencer recipe without running an author or compiler.

    The component closures retain ordinary assembly admission. Only the named
    entry may use the public checked-Core composition; every source, ABI,
    generation helper and the complete plan remains an artifact input.
    """
    if (contract.get("core_composition") != SEQUENCER_CORE_PROFILE
            or source != root / (SEQUENCER_CORE_ENTRY + ".hia")
            or contract.get("dependencies", []) != []):
        raise ValueError("unknown or misplaced aggregate sequencer Core composition profile")
    raw = _composition_file(root, SEQUENCER_CORE_PLAN)
    if len(raw) > 1048576:
        raise ValueError("composition plan exceeds 1 MiB")
    plan = load_json(raw)
    if (not isinstance(plan, dict) or json_bytes(plan) != raw
            or plan.get("schema") != "pipecat.hia.checked-core-composition.v1"
            or plan.get("profile") != SEQUENCER_CORE_PROFILE
            or plan.get("base_unit") != SEQUENCER_CORE_UNITS[0]
            or plan.get("exports") != list(SEQUENCER_CORE_EXPORTS)):
        raise ValueError("invalid canonical aggregate sequencer Core composition plan")
    units = plan.get("source_units")
    if (not isinstance(units, list) or len(units) != len(SEQUENCER_CORE_UNITS)
            or any(not isinstance(unit, dict) for unit in units)
            or [unit.get("module") for unit in units] != list(SEQUENCER_CORE_UNITS)):
        raise ValueError("aggregate sequencer composition requires its three fixed closed units")
    expected = {}
    header = b"hia-asm.v1 hepta.hia.program.v8 pipecat_aggregated_sequencer\n"
    for name, unit in zip(SEQUENCER_CORE_UNITS, units, strict=True):
        _, records = _assembly_inputs(root / (name + ".hia"), root)
        bodies = []
        for record in records:
            previous = expected.setdefault(record["module"], record)
            if previous != record:
                raise ValueError("aggregate sequencer input changed between closed units")
            body = _composition_file(root, record["module"] + ".hia")
            bodies.append(body.split(b"\n", 1)[1])
        unit_source = header + b"".join(bodies)
        if (len(unit_source) > 1048576 or len(unit_source.split(b"\n")) > 16384
                or unit != dict(module=name, inputs=records, source_sha256=sha256(unit_source),
                                source_bytes=len(unit_source), source_lines=len(unit_source.splitlines()))):
            raise ValueError("aggregate sequencer closed unit identity or source budget changed: " + name)
    entry_raw = _composition_file(root, SEQUENCER_CORE_ENTRY + ".hia")
    entry_abi = _composition_file(root, SEQUENCER_CORE_ENTRY + ".abi.json")
    if len(entry_raw) > 1048576 or len(entry_raw.split(b"\n")) > 16384:
        raise ValueError("aggregate sequencer entry exceeds unchanged assembly budget")
    expected[SEQUENCER_CORE_ENTRY] = dict(module=SEQUENCER_CORE_ENTRY, source_sha256=sha256(entry_raw),
                                    abi_sha256=sha256(entry_abi))
    for name in expected:
        other = root / (name + ".hepta")
        if other.exists() or other.is_symlink():
            raise ValueError("aggregate sequencer module has an ambiguous source suffix: " + name)
    for name in SEQUENCER_CORE_AUTHORS:
        for directory in ("text", "services", "protocol"):
            other = root / directory / Path(name).name
            if other != root / name and (other.exists() or other.is_symlink()):
                raise ValueError("ambiguous aggregate sequencer composition author: " + name)
    authors = [dict(path=name, sha256=sha256(_composition_file(root, name)))
               for name in SEQUENCER_CORE_AUTHORS]
    driver = dict(module=SEQUENCER_CORE_ENTRY, source_sha256=sha256(entry_raw),
                  source_bytes=len(entry_raw), source_lines=len(entry_raw.splitlines()))
    if (plan.get("source_inputs") != list(expected.values())
            or plan.get("generator_inputs") != authors or plan.get("driver") != driver
            or plan.get("source_sha256") != sha256(entry_raw)):
        raise ValueError("aggregate sequencer plan does not bind all current source and author bytes")
    records = list(expected.values()) + [dict(**row, kind="composition-author") for row in authors]
    records.append(dict(path=SEQUENCER_CORE_PLAN, sha256=sha256(raw), kind="composition-plan"))
    return raw, records


def _load_sequencer_composition_author(source_root, inputs):
    """Execute the single fixed composer; the other bound authors stay data."""
    authors = [row for row in inputs if row.get("kind") == "composition-author"]
    if [row.get("path") for row in authors] != list(SEQUENCER_CORE_AUTHORS):
        raise ValueError("incomplete fixed aggregate sequencer author inventory")
    for row in authors:
        if sha256(_composition_file(source_root, row["path"])) != row.get("sha256"):
            raise ValueError("aggregate sequencer author changed before composition: " + row["path"])
    name = SEQUENCER_CORE_COMPOSER
    if name in sys.modules:
        raise ValueError("aggregate sequencer composer was imported before its source binding")
    path = source_root / SEQUENCER_CORE_AUTHORS[0]
    raw = _composition_file(source_root, SEQUENCER_CORE_AUTHORS[0])
    if sha256(raw) != authors[0]["sha256"]:
        raise ValueError("aggregate sequencer composer changed before execution")
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), module.__dict__)
    if (sys.modules.get(name) is not module or module.__spec__.origin != str(path)
            or module.__file__ != str(path)):
        raise ValueError("aggregate sequencer composer module identity changed")
    return module


def _load_composition_author(source_root, inputs, profile=CLOSED_CORE_PROFILE):
    """Execute only the profile's bound author files, in dependency order.

    Ordinary import search cannot select another helper with the same name.
    Compiling the verified bytes also avoids trusting unrelated cached bytecode.
    This function is used by the isolated build worker, never the native loader.
    """
    if profile == SEQUENCER_CORE_PROFILE:
        return _load_sequencer_composition_author(source_root, inputs)
    if profile == TTS_CORE_PROFILE:
        return _load_tts_composition_author(source_root, inputs)
    if profile == CLOSED_CORE_PROFILE:
        authors, order = CLOSED_CORE_AUTHORS, CLOSED_CORE_IMPORT_ORDER
    elif profile == JSON_CORE_PROFILE:
        authors = CLOSED_CORE_AUTHORS + (JSON_CORE_AUTHOR,)
        order = CLOSED_CORE_IMPORT_ORDER + ("generate_bedrock_prepare_json",)
    else:
        raise ValueError("unknown checked Core author profile")
    paths = {Path(relative).stem: relative for relative in authors}
    expected = {row["path"]: row["sha256"] for row in inputs
                if row.get("kind") == "composition-author"}
    if set(paths) != set(order) or set(expected) != set(authors):
        raise ValueError("incomplete fixed composition author inventory")
    loaded = {}
    for name in order:
        if name in sys.modules:
            raise ValueError("composition author was imported before its source binding: " + name)
        relative = paths[name]
        path = source_root / relative
        raw = _composition_file(source_root, relative)
        if sha256(raw) != expected[relative]:
            raise ValueError("composition author changed before execution: " + relative)
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        exec(compile(raw, str(path), "exec"), module.__dict__)
        loaded[name] = module
        for previous, owner in loaded.items():
            if (sys.modules.get(previous) is not owner
                    or owner.__spec__.origin != str(source_root / paths[previous])
                    or owner.__file__ != str(source_root / paths[previous])):
                raise ValueError("composition author module identity changed: " + previous)
    return loaded[order[-1]]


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
    composition = None
    if "core_composition" in contract:
        source_root = Path(request["source_root"])
        composer = _load_composition_author(source_root, inputs, contract["core_composition"])
        program, composition = composer.compose_core(source_root=source_root)
        if (composition.get("profile") != contract["core_composition"]
                or composition.get("material_sha256") != sha256(assembled)
                or composition.get("source_inputs") != inputs
                or composition.get("final_core_sha256") != program.sha256
                or composition.get("every_patch_whole_core_verified") is not True
                or composition.get("final_whole_core_verified") is not True
                or composition.get("compiler_limits_unchanged") is not True):
            raise ValueError("checked Core composition receipt does not match the verified program")
    else:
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
    if composition is None:
        write_new(stem.with_suffix(".source.hia"), assembled)
    else:
        write_new(stem.with_suffix(".composition.inputs.json"), assembled)
        write_new(stem.with_suffix(".entry.hia"), raw)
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
    if composition is not None:
        report.update(build_profile=contract["core_composition"],
                      input_encoding="pipecat.hia.checked-core-composition.v1",
                      input_artifact=stem.with_suffix(".composition.inputs.json").name,
                      composition=composition)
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
