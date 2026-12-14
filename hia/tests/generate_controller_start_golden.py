#!/usr/bin/env python3
"""Record controller/start composition from actual original Rust only."""
from __future__ import annotations

import argparse
import ctypes as C
import hashlib
import json
from pathlib import Path
import random
import struct

from generate_start_full_golden import config_bytes, strategy

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DEFAULT_STARTS = [strategy(1), strategy(2, 3)]
MAX = (1 << 64) - 1


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def step(operation=0, kind=0, text="", now=0, argument=0, emit=False, reason=6):
    return [operation, kind, text, now, argument, emit, reason]


class Original:
    def __init__(self, path):
        path = Path(path).resolve()
        self.receipt = json.loads(path.with_name("receipt.json").read_text())
        if self.receipt["schema"] != "pipecat.hia.controller_start_oracle.v1":
            raise ValueError("unexpected actual-controller oracle schema")
        if digest(path) != self.receipt["artifact_sha256"]:
            raise ValueError("actual-controller library bytes differ from receipt")
        for relative, expected in self.receipt["original_sources"].items():
            if digest(ROOT / relative) != expected:
                raise ValueError("original controller source changed: " + relative)
        for key, relative in {
            "cargo_lock_sha256": "rust/Cargo.lock",
            "adapter_sha256": "hia/tests/controller_start_oracle.rs",
            "builder_sha256": "hia/tests/build_controller_start_oracle.py",
        }.items():
            if digest(ROOT / relative) != self.receipt[key]:
                raise ValueError("actual-controller provenance changed: " + relative)
        self.module = C.CDLL(str(path))
        signatures = {
            "cs_oracle_init": ([C.c_void_p, C.c_size_t, C.c_void_p, C.c_size_t], C.c_void_p),
            "cs_oracle_drop": ([C.c_void_p], None),
            "cs_oracle_step": ([C.c_void_p, C.c_uint32, C.c_uint32, C.c_void_p, C.c_size_t,
                                C.c_uint64, C.c_uint64, C.c_bool, C.c_uint32, C.POINTER(C.c_uint64)], C.c_uint32),
            "cs_oracle_snapshot": ([C.c_void_p, C.POINTER(C.c_uint64), C.POINTER(C.c_uint64), C.c_void_p], C.c_uint32),
        }
        for name, (args, result) in signatures.items():
            function = getattr(self.module, name)
            function.argtypes, function.restype = args, result

    def init(self, config, strategies):
        config_raw = b"" if config is None else struct.pack("<5Q", *config)
        start_raw = config_bytes(DEFAULT_STARTS if strategies is None else strategies)
        settings, starts = C.create_string_buffer(config_raw), C.create_string_buffer(start_raw)
        return self.module.cs_oracle_init(settings, len(config_raw), starts, len(start_raw))

    def snapshot(self, handle):
        state = (C.c_uint64 * 16)()
        starts = (C.c_uint64 * (5 + 5 * 64))()
        text = C.create_string_buffer(64000)
        length = self.module.cs_oracle_snapshot(handle, state, starts, text)
        header, rows, at = list(starts[:5]), [], 0
        for index in range(header[1]):
            kind, bot, active, deadline, size = starts[5 + index * 5:10 + index * 5]
            accumulated = text.raw[at:at + size].decode()
            at += size
            rows.append([kind, bot, active, deadline, accumulated])
        if at != length:
            raise ValueError("original start snapshot extent mismatch")
        return [list(state), [header, rows]]

    def step(self, handle, inputs):
        operation, kind, text, now, argument, emit, reason = inputs
        raw = text.encode()
        buffer = C.create_string_buffer(raw)
        output = (C.c_uint64 * (1 + 3 * 132))()
        status = self.module.cs_oracle_step(handle, operation, kind, buffer, len(raw), now,
                                            argument, emit, reason, output)
        events = [list(output[1 + index * 3:4 + index * 3]) for index in range(output[0])]
        return status, events


def input_cases():
    vad, transcription, external = strategy(1), strategy(2, 3), strategy(3)
    minimum = strategy(4, 3, 3)
    wake = strategy(5, timeout=50, phrases=["wake", "hey pipecat", "İ", "Σ", "world"])
    single = strategy(5, 5, timeout=50, phrases=["wake"])
    basic = [step(kind=1, now=1), step(kind=12, now=2), step(kind=5, now=3),
             step(kind=7, text="wake", now=4), step(kind=11, now=5, argument=3),
             step(kind=8, text="one", now=6), step(kind=9, text="one two", now=7),
             step(operation=1, now=10), step(kind=14, now=11),
             step(kind=10, now=12, argument=21), step(kind=6, now=13),
             step(operation=2, now=9), step(kind=8, text="one two three", now=14),
             step(operation=1, now=40), step(kind=7, text="", now=41),
             step(kind=3, now=42), step(kind=4, now=43), step(operation=7, now=44),
             step(operation=3, now=45, emit=False, reason=7), step(operation=6, now=46),
             step(operation=4, now=47), step(kind=7, text="wake", now=1),
             step(operation=5, now=1000), step(operation=8, now=0),
             step(kind=7, text="wake", now=0), step(operation=1, now=200)]
    yield "default-config-explicit-default-starts", None, None, basic
    yield "explicit-empty-starts", [10, 20, 3, 100, 31], [], basic
    yield "external-only", [10, 20, 3, 100, 11], [external], basic
    yield "wake-vad-transcription", [10, 20, 3, 100, 11], [wake, vad, transcription], basic
    yield "vad-wake-minimum", [10, 20, 3, 100, 11], [vad, wake, minimum], basic
    yield "minimum-wake-external", [10, 20, 3, 100, 11], [minimum, wake, external], basic
    yield "two-gates", [10, 20, 3, 100, 11], [wake, single, transcription], basic
    yield "transcription-before-wake", [10, 20, 3, 100, 11], [transcription, wake], basic

    for flags in range(32):
        yield "controller-config-flags-" + str(flags), [10, 20, 3, 100, flags], [
            wake, minimum, transcription, external, vad], basic

    yield "wake-reset-start-stop-event-order", [0, 0, 0, 100, 8], [minimum, wake], [
        step(kind=12), step(kind=7, text="wake", now=1), step(operation=8),
        step(kind=12, now=2), step(kind=7, text="wake", now=3)]
    yield "empty-transcript-starts-without-accepted-text", [10, 0, 0, 15, 11], [transcription], [
        step(kind=7), step(kind=8, text=" \u2003", now=5), step(operation=1, now=14),
        step(operation=1, now=15), step(kind=9, text="", now=16), step(operation=1, now=31)]
    yield "repeated-active-proposals-do-not-reset-minimum-bot", [100, 0, 0, 500, 11], [minimum, transcription], [
        step(kind=12), step(kind=7, text="one", now=1), step(kind=12, now=2),
        step(kind=7, text="one", now=3), step(operation=8), step(kind=13, now=4),
        step(kind=7, text="one", now=5)]
    yield "start-and-stop-resolvers-independent", [10, 0, 0, 100, 8], [external], [
        step(operation=8), step(kind=5, now=1), step(kind=6, now=2), step(operation=8),
        step(kind=4, now=3), step(kind=3, now=4), step(kind=4, now=5)]
    yield "custom-proposed-start-observed-without-external-resolver", [10, 0, 0, 100, 15], [wake], [
        step(kind=5, now=1), step(operation=8), step(kind=7, text="wake", now=2),
        step(kind=6, now=3), step(operation=8)]
    yield "model-gate-retains-stt-budget", [10, 30, 3, 100, 27], [vad, transcription], [
        step(kind=1), step(kind=7, text="words", now=1), step(kind=2, now=5),
        step(operation=2, now=7), step(operation=1, now=31), step(operation=1, now=32),
        step(kind=1, now=40), step(kind=2, now=41), step(kind=8, text="done", now=42),
        step(operation=2, now=41), step(operation=8)]
    yield "configure-model-while-inactive-audible", [10, 30, 3, 100, 11], [wake, vad, transcription], [
        step(kind=1), step(operation=7), step(kind=7, text="wake", now=1),
        step(operation=7), step(kind=2, now=2), step(operation=2, now=3),
        step(operation=1, now=28), step(operation=1, now=29)]
    yield "realtime-removes-transcriptions-and-persists-after-reset", [10, 40, 3, 100, 11], [
        wake, transcription, vad, strategy(2, 0), minimum], [
        step(kind=7, text="wake", now=1), step(kind=2, now=2), step(operation=6, now=3),
        step(operation=8), step(operation=1, now=12), step(operation=4, now=15),
        step(operation=8), step(kind=7, text="wake", now=1), step(kind=9, text="", now=2)]
    yield "cleanup-has-distinct-controller-and-start-clocks", [10, 0, 0, 100, 11], [wake, transcription], [
        step(kind=7, text="wake", now=100), step(operation=5, now=1000), step(operation=8),
        step(kind=7, text="wake", now=1), step(operation=5), step(operation=4), step(operation=8)]
    yield "wake-deadline-while-controller-audible", [10, 0, 0, 5, 11], [wake, vad], [
        step(kind=7, text="wake"), step(kind=1, now=1), step(operation=8),
        step(operation=1, now=51), step(operation=8), step(kind=2, now=52),
        step(operation=1, now=62)]
    yield "wake-keepalive-does-not-touch-controller-watchdog", [1000, 0, 0, 10, 11], [wake], [
        step(kind=7, text="wake"), step(kind=14, now=9), step(operation=8),
        step(kind=14, now=10), step(operation=8)]
    yield "minimum-zero-empty-turn-watchdog", [10, 0, 0, 0, 11], [strategy(4, 3, 0)], [
        step(kind=12), step(kind=7), step(kind=7, now=1), step(kind=12, now=2), step(kind=9, now=3)]
    yield "blank-predicates-are-distinct", [10, 0, 0, 100, 11], [minimum, transcription], [
        step(kind=12), step(kind=7, text="\u001c", now=1), step(operation=3, emit=False),
        step(kind=7, text="\u2003", now=2), step(operation=8), step(operation=1, now=102)]
    yield "metadata-updates-pass-through-inactive-gate", [10, 20, 3, 100, 11], [wake], [
        step(kind=10, now=1, argument=21), step(kind=11, now=2, argument=7),
        step(kind=10, now=3, argument=MAX), step(kind=11, now=4, argument=MAX),
        step(operation=4), step(operation=8), step(kind=7, text="wake"),
        step(kind=2, now=1), step(operation=1, now=15)]
    detailed_steps = [step(kind=257), step(kind=263, text="wake", now=1), step(kind=11, now=2, argument=3),
                      step(kind=265, text="draft", now=3), step(kind=264, text="done", now=4),
                      step(operation=1, now=12), step(operation=8)]
    yield "detailed-original-frame-variants", [10, 20, 3, 100, 11], [wake, vad, transcription], detailed_steps
    finish_steps = []
    for reason in range(1, 8):
        finish_steps += [step(kind=7, text="wake", now=reason * 3),
                         step(operation=3, emit=bool(reason & 1), reason=reason),
                         step(operation=8)]
    yield "explicit-finish-reasons-preserve-gates", [100, 0, 0, 100, 11], [wake, transcription], finish_steps
    gates = [strategy(5, 5, timeout=50, phrases=["wake"])] * 64
    yield "64-timeouts-detect-start-stop", [0, 0, 0, 100, 8], gates, [
        *[step(kind=7, text="wake") for _ in range(64)],
        step(kind=7, text="wake", now=50), step(operation=8),
        step(operation=1, now=100), step(operation=8)]
    yield "zero-duration-model-and-vad-boundaries", [0, 0, 0, 0, 27], [vad, transcription], [
        step(kind=1), step(kind=7, text="one"), step(kind=2), step(operation=2),
        step(kind=7, text="two", now=1), step(operation=8)]

    rng = random.Random(0x435354415254)
    phrases = [["wake"], ["hey pipecat", "world"], ["İ", "Σ"], ["\u0345", "ß"], ["世界", "_go"]]
    texts = ["", " ", "\u001c", "\u2003", "wake", "hey", "pipecat", "HEYPIPEcat!",
             "one", "one two three", "world", "ı", "Σ", "ς", "ß", "世界", "_go", "!" * 50, "noise" * 60]
    for case in range(24):
        strategies = []
        for _ in range(rng.randrange(0, 8)):
            kind = rng.randrange(1, 6)
            strategies.append(strategy(kind, rng.randrange(8), rng.randrange(5),
                                       rng.choice([1, 7, 50, 200]) if kind == 5 else 0,
                                       rng.choice(phrases) if kind == 5 else []))
        config = [rng.choice([0, 1, 10, 50]), rng.choice([0, 5, 20, 60]), rng.choice([0, 3, 10]),
                  rng.choice([0, 7, 100, 500]), rng.randrange(32)]
        inputs, now = [], 0
        for _ in range(180):
            now = max(0, now + rng.choice([-5, 0, 1, 2, 5, 9, 20, 50]))
            pick = rng.randrange(100)
            operation = 0 if pick < 65 else 1 if pick < 75 else 2 if pick < 81 else 3 if pick < 85 else (
                4 if pick < 89 else 5 if pick < 92 else 6 if pick < 95 else 7 if pick < 98 else 8)
            kind = rng.randrange(16)
            if kind in (1, 7, 8, 9) and rng.randrange(2):
                kind |= 256
            inputs.append(step(operation, kind, rng.choice(texts), now,
                               rng.choice([0, 1, 7, 21, 60, MAX]), bool(rng.randrange(2)), rng.randrange(1, 8)))
        yield "seeded-" + str(case), config, strategies, inputs


def collect(original):
    cases = []
    for name, config, strategies, inputs in input_cases():
        handle = original.init(config, strategies)
        if not handle:
            raise ValueError("original controller constructor rejected: " + name)
        case = {"name": name, "config": config, "strategies": strategies,
                "initial": original.snapshot(handle), "steps": []}
        try:
            for values in inputs:
                result = original.step(handle, values)
                case["steps"].append([values, list(result), original.snapshot(handle)])
        finally:
            original.module.cs_oracle_drop(handle)
        cases.append(case)
    return {"schema": "pipecat.hia.controller_start_original_observations.v1", "sequences": cases}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=HERE / "data/controller_start_original_golden.json")
    args = parser.parse_args()
    original = Original(args.oracle)
    observations = collect(original)
    raw = json.dumps(observations, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(raw)
    paths = list(original.receipt["original_sources"]) + ["rust/Cargo.lock",
        "hia/tests/controller_start_oracle.rs", "hia/tests/build_controller_start_oracle.py",
        "hia/tests/generate_controller_start_golden.py", "hia/tests/generate_start_full_golden.py",
        "hia/tests/build_wake_oracle.py", "hia/tests/wake_oracle.rs",
        "hia/turns/data/unicode16.json", "hia/turns/data/regex_size_profile.json"]
    receipt = {"schema": "pipecat.hia.controller_start_golden_receipt.v1",
               "golden_sha256": hashlib.sha256(raw).hexdigest(),
               "sources": {path: digest(ROOT / path) for path in paths},
               "oracle_receipt": original.receipt,
               "sequence_count": len(observations["sequences"]),
               "step_count": sum(len(case["steps"]) for case in observations["sequences"]),
               "expectations": "Actual original controller, stop source and exact start-strategy prefix; no HIA executed while recording",
               "wall_clock_profile": "Source VAD timestamps zero; detailed frame metadata retained; nonzero native delivery delay checked separately"}
    args.output.with_suffix(".receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps({key: receipt[key] for key in ["sequence_count", "step_count", "golden_sha256"]}))


if __name__ == "__main__":
    main()
