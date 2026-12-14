"""Load source-bound HIA libraries; test transport and builds remain hosted."""
from __future__ import annotations

import atexit
import ctypes as C
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


HIA_ROOT = Path(__file__).resolve().parents[1]
_TEMPORARIES = []
_MODULES = {}
_spec = importlib.util.spec_from_file_location("pipecat_hia_build", HIA_ROOT / "tools" / "build.py")
_build = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_build)
_TYPES = {"i8": C.c_int8, "u8": C.c_uint8, "i16": C.c_int16, "u16": C.c_uint16,
          "i32": C.c_int32, "u32": C.c_uint32, "i64": C.c_int64, "u64": C.c_uint64,
          "isize": C.c_int64, "usize": C.c_uint64, "bool": C.c_uint8, "unit": None}


def _digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _cleanup():
    for directory in _TEMPORARIES:
        directory.cleanup()


atexit.register(_cleanup)


def load_module(name):
    """Return a ctypes.CDLL with exact scalar/borrowed signatures configured.

    PIPECAT_HEPTA_ROOT selects the pinned compiler. PIPECAT_HIA_BUILD_DIR can
    instead select a prebuilt tree; source, ABI, lock and artifact hashes are
    checked before loading. Missing tools fail explicitly; there is no fallback.
    Borrowed functions return a uint64: ABI status high32, Core status low32.
    """
    parts = Path(name).parts
    if not parts or Path(name).is_absolute() or any(not p.isidentifier() or not p.isascii() for p in parts):
        raise ValueError("invalid module name")
    source = HIA_ROOT / (name + ".hia")
    if not source.is_file():
        source = HIA_ROOT / (name + ".hepta")
    source_hash = _digest(source)
    abi = source.with_suffix(".abi.json")
    abi_hash = _digest(abi) if abi.is_file() else None
    lock_hash = _digest(HIA_ROOT / "toolchain.lock.json")
    assembled, inputs = _build.module_inputs(source, HIA_ROOT)
    assembled_hash = hashlib.sha256(assembled).hexdigest()
    identity = (source_hash, abi_hash, lock_hash, assembled_hash,
                hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest())
    if name in _MODULES:
        library, previous = _MODULES[name]
        if previous != identity:
            raise RuntimeError("module changed after native load: " + name)
        return library
    existing = os.environ.get("PIPECAT_HIA_BUILD_DIR")
    if existing:
        output = Path(existing).resolve()
    else:
        hepta = os.environ.get("PIPECAT_HEPTA_ROOT")
        if not hepta:
            raise RuntimeError("set PIPECAT_HEPTA_ROOT to the compiler pinned in hia/toolchain.lock.json")
        temporary = tempfile.TemporaryDirectory(prefix="pipecat-hia-test-")
        _TEMPORARIES.append(temporary)
        output = Path(temporary.name) / "native"
        result = subprocess.run([sys.executable, "-I", "-B", str(HIA_ROOT / "tools" / "build.py"),
                                 "--hepta", hepta, "--module", name, "--kind", "shared",
                                 "--output", str(output), "--jobs", "1"],
                                capture_output=True, text=True, timeout=360)
        if result.returncode:
            raise RuntimeError("native build failed for " + name + ":\n" + (result.stderr or result.stdout))
    stem = output / name
    receipt = json.loads(stem.with_suffix(".build.json").read_text())
    if (receipt.get("schema") != "pipecat.hia.module-build.v1"
            or receipt.get("module") != name or receipt.get("status") != "NATIVE_EMITTED"
            or receipt.get("source_sha256") != source_hash or receipt.get("abi_sha256") != abi_hash
            or receipt.get("inputs") != inputs
            or receipt.get("assembled_source_sha256") != assembled_hash
            or receipt.get("compiler", {}).get("lock_sha256") != lock_hash):
        raise RuntimeError("native receipt does not match current module inputs: " + name)
    artifact = stem.with_suffix(".so")
    shared = receipt["artifacts"]["shared"]
    if _digest(artifact) != shared["artifact_sha256"]:
        raise RuntimeError("native artifact changed after compilation: " + name)
    claims = shared["claims"]
    if claims["direct_machine_code"] is not True or any(claims[key] for key in
            ("fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used")):
        raise RuntimeError("native test requires direct HIA machine code")
    library = C.CDLL(str(artifact))
    for symbol, signature in receipt["signatures"].items():
        fn = getattr(library, symbol)
        argtypes = []
        for typ in signature["params"]:
            argtypes.extend((C.c_void_p, C.c_uint64) if typ in ("readbuf", "mutbuf") else (_TYPES[typ],))
        fn.argtypes = argtypes
        returns = signature["returns"]
        fn.restype = C.c_uint64 if signature["borrowed"] else (_TYPES[returns[0]] if returns else None)
    library.hia_receipt = receipt
    library.hia_artifact = artifact
    _MODULES[name] = (library, identity)
    return library


class Buffer:
    """Live foreign allocation with a logical extent and outside canaries."""

    def __init__(self, data_or_size, *, fill=0):
        data = bytes([fill]) * data_or_size if isinstance(data_or_size, int) else bytes(data_or_size)
        self.size = len(data)
        self.prefix = bytes(range(32))
        self.suffix = bytes(reversed(range(32)))
        self._buffer = C.create_string_buffer(self.prefix + data + self.suffix)
        self.pointer = C.c_void_p(C.addressof(self._buffer) + len(self.prefix))
        self.ptr = self.pointer

    def bytes(self):
        return self._buffer.raw[len(self.prefix):len(self.prefix) + self.size]

    def assert_canaries(self):
        raw = self._buffer.raw
        assert raw[:len(self.prefix)] == self.prefix, "native prefix canary changed"
        assert raw[len(self.prefix) + self.size:len(self.prefix) + self.size + len(self.suffix)] == self.suffix, "native suffix canary changed"
