#!/usr/bin/env python3
"""Record original Rust observations for mandatory, compiler-free CI comparisons.

This generator never imports the native test loader, compiles HIA, or loads an
HIA shared object. All expected behavior comes from the SHA-verified original
Rust oracle. The frozen Unicode author is used only to enumerate cache probes.
"""
from __future__ import annotations

import argparse
import ctypes as C
import hashlib
import importlib.util
import json
from pathlib import Path
import random
import re
import struct


ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
SOURCE_PATHS = {
    "original_source_sha256": "rust/crates/pipecat-turns/src/strategies.rs",
    "adapter_sha256": "hia/tests/wake_oracle.rs",
    "cargo_lock_sha256": "rust/Cargo.lock",
    "unicode_data_sha256": "hia/turns/data/unicode16.json",
    "regex_size_profile_sha256": "hia/turns/data/regex_size_profile.json",
}


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def phrases_bytes(phrases):
    rows = [p.encode() for p in phrases]
    return struct.pack("<Q", len(rows)) + b"".join(struct.pack("<Q", len(row)) + row for row in rows)


class Original:
    def __init__(self, path):
        path = Path(path).resolve()
        self.receipt = json.loads(path.with_name("receipt.json").read_text())
        if self.receipt["schema"] != "pipecat.hia.wake_oracle.v1":
            raise ValueError("unexpected original oracle identity")
        if digest(path) != self.receipt["artifact_sha256"]:
            raise ValueError("original oracle bytes differ from receipt")
        for key, relative in SOURCE_PATHS.items():
            if digest(ROOT / relative) != self.receipt[key]:
                raise ValueError("original oracle does not match " + relative)
        self.module = C.CDLL(str(path))
        signatures = {
            "wake_oracle_init": ([C.c_void_p, C.c_size_t, C.c_uint64, C.c_bool, C.c_bool], C.c_void_p),
            "wake_oracle_drop": ([C.c_void_p], None),
            "wake_oracle_process": ([C.c_void_p, C.c_uint32, C.c_void_p, C.c_size_t, C.c_uint64], C.c_uint32),
            "wake_oracle_advance": ([C.c_void_p, C.c_uint64], C.c_uint32),
            "wake_oracle_started": ([C.c_void_p, C.c_uint64], None),
            "wake_oracle_stopped": ([C.c_void_p], None),
            "wake_oracle_reset": ([C.c_void_p], None),
            "wake_oracle_state": ([C.c_void_p, C.POINTER(C.c_uint64), C.c_void_p], C.c_uint32),
            "wake_oracle_unicode": ([C.c_uint32, C.c_uint32, C.POINTER(C.c_uint64)], None),
            "wake_oracle_regex_cost": ([C.c_void_p, C.c_size_t], C.c_uint64),
        }
        for name, (args, result) in signatures.items():
            function = getattr(self.module, name)
            function.argtypes, function.restype = args, result

    def init(self, phrases, timeout=50, single=False, interruptions=True):
        raw = phrases_bytes(phrases)
        buffer = C.create_string_buffer(raw)
        return self.module.wake_oracle_init(buffer, len(raw), timeout, single, interruptions)

    def cost(self, pattern):
        raw = pattern.encode()
        buffer = C.create_string_buffer(raw)
        value = self.module.wake_oracle_regex_cost(buffer, len(raw))
        if value == (1 << 64) - 1:
            raise ValueError("original compiler rejected cost probe: " + repr(pattern))
        return [value >> 32, value & 0xFFFFFFFF]

    def state(self, handle):
        words = (C.c_uint64 * 4)()
        text = C.create_string_buffer(1000)
        size = self.module.wake_oracle_state(handle, words, text)
        return [list(words), text.raw[:size].decode()]

    def step(self, handle, operation, text, now):
        module = self.module
        if operation < 10:
            raw = text.encode()
            buffer = C.create_string_buffer(raw)
            return module.wake_oracle_process(handle, operation, buffer, len(raw), now)
        if operation == 10:
            return module.wake_oracle_advance(handle, now)
        if operation == 11:
            module.wake_oracle_started(handle, now)
        elif operation == 12:
            module.wake_oracle_stopped(handle)
        else:
            module.wake_oracle_reset(handle)
        return None


def collect(original):
    data = json.loads((ROOT / "hia/turns/data/unicode16.json").read_text())
    spec = importlib.util.spec_from_file_location("wake_probe_inputs", ROOT / "hia/turns/generate_wake_unicode.py")
    author = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(author)
    result = {"schema": "pipecat.hia.wake_original_observations.v1"}

    unicode_blocks, canonical = [], set()
    records = (C.c_uint64 * (4096 * 2))()
    for start in range(0, 0x110000, 4096):
        count = min(4096, 0x110000 - start)
        original.module.wake_oracle_unicode(start, count, records)
        block = bytearray()
        for offset in range(count):
            word, folded = records[offset * 2], records[offset * 2 + 1]
            block += struct.pack("<QQ", word, folded)
            if folded != start + offset:
                canonical.add(folded)
        unicode_blocks.append([start, count, hashlib.sha256(block).hexdigest()])
    result["unicode_blocks"] = unicode_blocks
    print("recorded all Unicode codepoints", flush=True)

    result["base_costs"] = [["^", *original.cost("^")],
                             [r"(?i)^[\s\x1c-\x1f]*", *original.cost(r"(?i)^[\s\x1c-\x1f]*")]]
    scalars = canonical | {0, 32, 33, 127, 128, 2047, 2048, 0xFFFF, 0x10000, 0x10FFFF}
    result["literal_costs"] = [[cp, *original.cost("(?i)^(?:" + re.escape(chr(cp)) + ")")]
                               for cp in sorted(scalars)]
    classes, _, gap_id, profiles = author.cache_profiles(tuple(map(tuple, data["simple_fold"])))
    cache_classes = []
    for cp, profile in classes:
        for offset, _ in profiles[profile]:
            padding = offset - 3
            pattern = "(?i)^(?:" + re.escape(chr(cp)) + ")(?-i:!{" + str(padding) + "})"
            cache_classes.append([cp, offset, *original.cost(pattern)])
    cache_spaces = []
    for offset, _ in profiles[gap_id]:
        padding = offset - 4
        pattern = r"(?i)^[\s\x1c-\x1f]*(?-i:!{" + str(padding) + "})"
        cache_spaces.append([offset, *original.cost(pattern)])
    result["cache_classes"], result["cache_spaces"] = cache_classes, cache_spaces
    print("recorded original class and cache costs", flush=True)

    rng = random.Random(0x4F524947494E414C)
    phrase_sets = [["hey pipecat"], [" hello ", "world", "K", "İ"], ["\u0345", "ß", "σ"],
                   ["世界", "_go", "!!!"], ["a" * 250], ["a " * 124 + "a"], ["Σ " * 124 + "Σ"],
                   ["a " * 81 + "a" * 7], ["a " * 81 + "a" * 7 + "!"],
                   ["\u0345" * 194], ["\u0345" * 195]]
    texts = ["", "hey", "pipecat!", "HEYPIPEcat", "hello world", "K", "ı", "ẞ", "Ι", "ς",
             "世界", "_go", "interim", "!!!", "a" * 251, "a " * 125, "Σ " * 125, "noise" * 70]
    cases = []
    for phrases in phrase_sets:
        for single in (False, True):
            handle = original.init(phrases, 50, single, True)
            case = dict(phrases=phrases, timeout=50, single=single, interruptions=True,
                        admitted=bool(handle), steps=[])
            cases.append(case)
            if not handle:
                continue
            try:
                now = 0
                for _ in range(300):
                    now = max(0, now + rng.randrange(-8, 14))
                    operation = rng.randrange(14)
                    text = rng.choice(texts) if operation < 10 else ""
                    decision = original.step(handle, operation, text, now)
                    words, accumulated = original.state(handle)
                    case["steps"].append([operation, text, now, decision, words, accumulated])
            finally:
                original.module.wake_oracle_drop(handle)
    result["sequences"] = cases

    rng = random.Random(0x41444D495353494F4E)
    representatives = sorted(canonical)
    special = ["a", "Σ", "K", "ß", "\u0345", "界", "!", ".", "\0", "İ", "ı", "\u200b"]
    spaces = {9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 133, 160, 5760,
              *range(8192, 8203), 8232, 8233, 8239, 8287, 12288}
    separators = [chr(cp) for cp in sorted(spaces)]
    configs = [["\U00010000" * 250] * 64, [""], [" "], ["a" * 251]]
    for _ in range(200):
        parts = []
        space_probability = rng.random() * .65
        for _ in range(rng.randrange(1, 252)):
            if rng.random() < space_probability:
                parts.append(rng.choice(separators))
            else:
                parts.append(rng.choice(special) if rng.random() < .5 else chr(rng.choice(representatives)))
        configs.append(["".join(parts)])
    admissions = []
    for phrases in configs:
        handle = original.init(phrases)
        admissions.append([phrases, bool(handle)])
        if handle:
            original.module.wake_oracle_drop(handle)
    result["admissions"] = admissions
    print("recorded original admission and event/state sequences", flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=HERE / "data/wake_original_golden.json")
    args = parser.parse_args()
    original = Original(args.oracle)
    observations = collect(original)
    output = args.output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(observations, ensure_ascii=False, separators=(",", ":")) + "\n")
    source_hashes = {relative: digest(ROOT / relative) for relative in SOURCE_PATHS.values()}
    for relative in ("hia/tests/generate_wake_golden.py", "hia/turns/generate_wake_unicode.py"):
        source_hashes[relative] = digest(ROOT / relative)
    receipt = dict(schema="pipecat.hia.wake_original_golden.v1", observations_sha256=digest(output),
                   source_hashes=source_hashes, oracle=original.receipt,
                   producer="Only the SHA-verified original Rust oracle library was loaded; no HIA build or execution",
                   counts={"unicode_codepoints": 0x110000, "unicode_blocks": len(observations["unicode_blocks"]),
                           "literal_costs": len(observations["literal_costs"]),
                           "literal_cache_positions": len(observations["cache_classes"]),
                           "whitespace_cache_positions": len(observations["cache_spaces"]),
                           "sequence_configurations": len(observations["sequences"]),
                           "sequence_operations": sum(len(c["steps"]) for c in observations["sequences"]),
                           "admission_configurations": len(observations["admissions"])})
    receipt_path = output.with_suffix(".receipt.json")
    receipt_path.write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps({"observations": str(output), "receipt": str(receipt_path), "counts": receipt["counts"]}))


if __name__ == "__main__":
    main()
