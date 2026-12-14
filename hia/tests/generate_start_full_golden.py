#!/usr/bin/env python3
"""Record complete ordered-start observations from the verified actual Rust oracle.

This recorder never imports the HIA loader or executes HIA. Mandatory checked-in
observations let normal CI compare the same original behavior without Rust.
"""
from __future__ import annotations

import argparse
import ctypes as C
import hashlib
import json
from pathlib import Path
import random
import struct


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
SOURCE_PATHS = {
    "original_source_sha256": "rust/crates/pipecat-turns/src/strategies.rs",
    "cargo_lock_sha256": "rust/Cargo.lock",
    "adapter_sha256": "hia/tests/start_full_oracle.rs",
    "builder_sha256": "hia/tests/build_start_full_oracle.py",
}
MAX = (1 << 64) - 1
DAY = 86_400_000_000_000


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def strategy(kind, flags=1, minimum=0, timeout=0, phrases=()):
    return [kind, flags, minimum, timeout, list(phrases)]


def config_bytes(strategies):
    output = bytearray(struct.pack("<Q", len(strategies)))
    for kind, flags, minimum, timeout, phrases in strategies:
        output += struct.pack("<5Q", kind, flags, minimum, timeout, len(phrases))
        for phrase in phrases:
            raw = phrase.encode() if isinstance(phrase, str) else phrase
            output += struct.pack("<Q", len(raw)) + raw
    return bytes(output)


class Original:
    def __init__(self, path):
        path = Path(path).resolve()
        self.receipt = json.loads(path.with_name("receipt.json").read_text())
        if self.receipt["schema"] != "pipecat.hia.start_full_oracle.v1":
            raise ValueError("unexpected full-start oracle schema")
        if digest(path) != self.receipt["artifact_sha256"]:
            raise ValueError("original Rust library bytes differ from receipt")
        for key, relative in SOURCE_PATHS.items():
            if digest(ROOT / relative) != self.receipt[key]:
                raise ValueError("oracle source changed: " + relative)
        dependency = self.receipt["dependencies"]
        for key, relative in {
            "unicode_data_sha256": "hia/turns/data/unicode16.json",
            "regex_size_profile_sha256": "hia/turns/data/regex_size_profile.json",
        }.items():
            if digest(ROOT / relative) != dependency[key]:
                raise ValueError("pinned regex provenance changed: " + relative)
        self.module = C.CDLL(str(path))
        signatures = {
            "start_full_oracle_init": ([C.c_void_p, C.c_size_t], C.c_void_p),
            "start_full_oracle_default": ([], C.c_void_p),
            "start_full_oracle_drop": ([C.c_void_p], None),
            "start_full_oracle_step": ([C.c_void_p, C.c_uint32, C.c_void_p, C.c_size_t,
                                        C.c_uint64, C.POINTER(C.c_uint64)], C.c_uint32),
            "start_full_oracle_snapshot": ([C.c_void_p, C.POINTER(C.c_uint64), C.c_void_p], C.c_uint32),
        }
        for name, (args, result) in signatures.items():
            function = getattr(self.module, name)
            function.argtypes, function.restype = args, result

    def init_raw(self, raw):
        buffer = C.create_string_buffer(raw)
        return self.module.start_full_oracle_init(buffer, len(raw))

    def init(self, strategies):
        return self.module.start_full_oracle_default() if strategies is None else self.init_raw(config_bytes(strategies))

    def snapshot(self, handle):
        words = (C.c_uint64 * (5 + 5 * 64))()
        text = C.create_string_buffer(64000)
        length = self.module.start_full_oracle_snapshot(handle, words, text)
        header, rows, at = list(words[:5]), [], 0
        for index in range(header[1]):
            kind, bot, active, deadline, size = words[5 + 5 * index:10 + 5 * index]
            accumulated = text.raw[at:at + size].decode()
            at += size
            rows.append([kind, bot, active, deadline, accumulated])
        if at != length:
            raise ValueError("original snapshot shape mismatch")
        return [header, rows]

    def step(self, handle, operation, text, now):
        raw = text.encode()
        buffer = C.create_string_buffer(raw)
        output = (C.c_uint64 * (1 + 3 * 65))()
        result = self.module.start_full_oracle_step(handle, operation, buffer, len(raw), now, output)
        events = [list(output[1 + i * 3:4 + i * 3]) for i in range(output[0])]
        return result, events


def input_cases():
    vad = strategy(1)
    transcription = strategy(2, 3)
    external = strategy(3)
    minimum = strategy(4, 3, 3)
    wake = strategy(5, 1, timeout=50, phrases=["hey pipecat", "wake", "İ", "Σ", "world"])
    single = strategy(5, 5, timeout=50, phrases=["wake"])
    normal_steps = [[6, "", 0], [2, "", 1], [3, "wake", 2], [2, "hey", 3],
                    [2, "pipecat!", 4], [1, "", 5], [2, "one", 6], [2, "one two three", 7],
                    [7, "", 8], [2, "x", 9], [4, "", 10], [5, "", 11], [8, "", 12], [9, "", 13],
                    [12, "", 14], [16, "", 14], [10, "", 49], [10, "", 80],
                    [11, "", 82], [13, "", 83], [14, "", 84], [15, "", 85]]
    configurations = [
        ("default", None), ("empty", []),
        ("vad", [vad]), ("final-only", [strategy(2, 0)]),
        ("external", [strategy(3, 0)]), ("minimum-zero", [strategy(4, 3, 0)]),
        ("minimum-huge", [strategy(4, 1, MAX)]),
        ("reset-through-fallback", [minimum, transcription, external]),
        ("wake-vad-transcription", [wake, vad, transcription]),
        ("vad-wake-minimum", [vad, wake, minimum]),
        ("minimum-wake-external", [minimum, wake, external]),
        ("external-wake", [external, wake, transcription]),
        ("transcription-before-wake", [transcription, wake]),
        ("single-gate", [single, minimum, transcription]),
        ("multiple-gates", [wake, single, transcription, external]),
        ("unicode-boundaries", [strategy(5, 3, timeout=50, phrases=["\u0345", "ß", "σ", "世界", "_go", "!!!"]), minimum]),
        ("phrase-priority", [strategy(5, 0, timeout=7, phrases=["hello", "hello world", "hello"]), transcription]),
        ("punctuation-gate", [strategy(5, 1, timeout=1, phrases=["!!!"]), transcription]),
    ]
    for name, config in configurations:
        yield name, config, normal_steps

    yield "overdue-start-refresh", [wake, single, minimum], [
        [2, "wake", 0], [2, "wake", 1], [11, "", 80], [16, "", 0],
        [10, "", 81], [12, "", 100], [16, "", 100], [10, "", 130],
        [2, "wake", 131], [11, "", 1], [16, "", 0]]
    yield "earlier-start-does-not-refresh-later-gate", [vad, wake, transcription], [
        [2, "wake", 0], [1, "", 40], [16, "", 0], [1, "", 50],
        [2, "wake", 51], [2, "x", 60], [16, "", 0]]
    yield "gate-blocks-bot-state-observation", [wake, minimum], [
        [6, "", 0], [2, "wake", 1], [2, "one", 2], [6, "", 3], [2, "one", 4],
        [12, "", 5], [2, "one", 6], [11, "", 7], [2, "one", 8]]
    yield "removal-retains-gates-and-reindexes-events", [
        strategy(2, 1), wake, strategy(2, 0), single, strategy(2, 1), external], [
        [2, "wake", 0], [14, "", 0], [2, "wake", 1], [2, "wake", 2],
        [12, "", 3], [14, "", 4], [10, "", 100], [16, "", 0], [13, "", 0]]
    yield "maximum-timeout-and-monotonic-regression", [
        strategy(5, 1, timeout=DAY, phrases=["wake"]), external], [
        [2, "wake", MAX - 2 * DAY], [9, "", MAX - 2 * DAY - 1],
        [16, "", 0], [10, "", MAX - DAY - 1], [10, "", MAX - DAY],
        [2, "wake", MAX - DAY], [10, "", MAX], [16, "", 0]]
    all_gates = [strategy(5, 5, timeout=50, phrases=["wake"]) for _ in range(64)]
    yield "64-timeouts-before-redetection", all_gates, [[2, "wake", 0]] * 64 + [
        [2, "wake", 50], [16, "", 0], [10, "", 100], [14, "", 0]]
    yield "ring-tail-and-whitespace", [wake, minimum], [
        [2, "noise" * 70, 0], [2, "hey", 1], [3, "pipecat", 2], [2, "pipecat", 3],
        [13, "", 4], [2, "x" * 249 + "hey", 0], [2, "pipecat", 1],
        [13, "", 2], [2, "hey\u001c\u001f\u0085pipecat", 0],
        [13, "", 1], [2, "ı", 0], [13, "", 1], [2, "ς", 0],
        [13, "", 1], [2, "before\u0345Ιafter", 0]]

    rng = random.Random(0x46554C4C53544152)
    texts = ["", " ", "\u001c\u001f", "one", "one two", "one\u2003two\u001fthree",
             "hey", "pipecat", "HEYPIPEcat!", "wake", "world", "Ι", "İ", "ı",
             "Σ", "ς", "ß", "ẞ", "世界", "_go", "!!!", "noise" * 60]
    phrase_sets = [["wake"], ["hey pipecat", "world"], ["İ", "Σ"], ["\u0345", "ß"],
                   ["世界", "_go"], ["hello", "hello world"], ["wake", "wake"]]
    for case in range(30):
        config = []
        for _ in range(rng.randrange(1, 10)):
            kind = rng.randrange(1, 6)
            config.append(strategy(kind, rng.randrange(8), rng.randrange(6),
                                   rng.choice([1, 7, 50, 200]) if kind == 5 else 0,
                                   rng.choice(phrase_sets) if kind == 5 else []))
        steps = [[6, "", 0], [2, "wake", 1], [2, "hey pipecat", 2]]
        now = 2
        for index in range(180):
            now = max(0, now + rng.choice([-5, 0, 1, 2, 5, 9, 13, 50]))
            pick = rng.randrange(100)
            operation = rng.randrange(10) if pick < 70 else (
                10 if pick < 80 else 11 if pick < 86 else 12 if pick < 90 else
                13 if pick < 94 else 14 if pick < 96 else 15 if pick < 98 else 16)
            steps.append([operation, rng.choice(texts) if operation < 10 else "", now])
        yield "seeded-" + str(case), config, steps


def admission_cases():
    yield "empty", []
    yield "64-ordinary", [strategy(1)] * 64
    yield "65-ordinary", [strategy(1)] * 65
    yield "64-gates", [strategy(5, timeout=1, phrases=["wake"])] * 64
    yield "65-total-phrases", [strategy(5, timeout=1, phrases=["a"] * 32),
                               strategy(5, timeout=1, phrases=["b"] * 33)]
    yield "64000-phrase-bytes", [strategy(5, timeout=DAY, phrases=["🙂" * 250] * 64)]
    for kind in [0, 1, 2, 3, 4, 5, 6, MAX]:
        for flags in [0, 1, 2, 3, 4, 5, 6, 7, 8, MAX]:
            yield "kind-flags-" + str(kind) + "-" + str(flags), [
                strategy(kind, flags, MAX, 1, ["wake"] if kind == 5 else [])]
    for timeout in [0, 1, DAY, DAY + 1, MAX]:
        yield "timeout-" + str(timeout), [strategy(5, timeout=timeout, phrases=["wake"])]
    for phrase in ["", " ", "\u001c\u001f", "x" * 250, "x" * 251, "!!!", "\0",
                   "a " * 81 + "a" * 7, "a " * 81 + "a" * 7 + "!", "\u0345" * 194,
                   "\u0345" * 195, "Σ " * 124 + "Σ", "hey\u200bpipecat"]:
        yield "phrase-" + repr(phrase), [strategy(5, timeout=1, phrases=[phrase])]
    yield "empty-phrase-list", [strategy(5, timeout=1)]
    yield "65-phrases", [strategy(5, timeout=1, phrases=["wake"] * 65)]
    yield "ordinary-with-phrase", [strategy(1, phrases=["wake"])]


def collect(original):
    sequences = []
    for name, config, inputs in input_cases():
        handle = original.init(config)
        if not handle:
            raise ValueError("sequence constructor rejected: " + name)
        case = {"name": name, "strategies": config, "initial": original.snapshot(handle), "steps": []}
        try:
            for operation, text, now in inputs:
                result, events = original.step(handle, operation, text, now)
                case["steps"].append([operation, text, now, result, events, original.snapshot(handle)])
        finally:
            original.module.start_full_oracle_drop(handle)
        sequences.append(case)
    admissions = []
    for name, config in admission_cases():
        handle = original.init(config)
        admissions.append([name, config, bool(handle)])
        if handle:
            original.module.start_full_oracle_drop(handle)
    invalid_serialized = []
    valid = config_bytes([strategy(1), strategy(5, timeout=1, phrases=["wake", "İ"])])
    raw_inputs = [valid[:end] for end in range(len(valid))] + [valid + b"\0",
        struct.pack("<Q", MAX), struct.pack("<Q", 0) + b"\0",
        config_bytes([strategy(5, timeout=1, phrases=[b"\xff"])])]
    for raw in raw_inputs:
        handle = original.init_raw(raw)
        invalid_serialized.append([raw.hex(), bool(handle)])
        if handle:
            original.module.start_full_oracle_drop(handle)
    return {"schema": "pipecat.hia.start_full_original_observations.v1",
            "sequences": sequences, "admissions": admissions, "serialized": invalid_serialized}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=HERE / "data/start_full_original_golden.json")
    args = parser.parse_args()
    original = Original(args.oracle)
    observations = collect(original)
    raw = json.dumps(observations, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(raw)
    source_paths = list(SOURCE_PATHS.values()) + [
        "hia/tests/generate_start_full_golden.py", "hia/tests/build_wake_oracle.py",
        "hia/tests/wake_oracle.rs", "hia/turns/data/unicode16.json", "hia/turns/data/regex_size_profile.json"]
    receipt = {"schema": "pipecat.hia.start_full_golden_receipt.v1",
               "golden_sha256": hashlib.sha256(raw).hexdigest(),
               "sources": {p: digest(ROOT / p) for p in source_paths},
               "oracle_receipt": original.receipt,
               "sequence_count": len(observations["sequences"]),
               "step_count": sum(len(case["steps"]) for case in observations["sequences"]),
               "admission_count": len(observations["admissions"]),
               "serialized_count": len(observations["serialized"]),
               "expectations": "Actual unmodified original Rust strategy prefix; no HIA executed while recording"}
    receipt_path = args.output.with_suffix(".receipt.json")
    receipt_path.write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps({key: receipt[key] for key in
                      ["sequence_count", "step_count", "admission_count", "serialized_count", "golden_sha256"]}))


if __name__ == "__main__":
    main()
