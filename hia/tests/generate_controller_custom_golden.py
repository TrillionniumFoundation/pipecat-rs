#!/usr/bin/env python3
"""Record custom-controller observations from actual original Rust only."""
from __future__ import annotations

import argparse
import ctypes as C
import hashlib
import json
from pathlib import Path
import random
import struct

from generate_start_full_golden import config_bytes, strategy
from generate_controller_start_golden import step

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
MAX = (1 << 64) - 1
DEFAULT_STARTS = [strategy(1), strategy(2, 3)]


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def stop_strategy(kind, timeout=0, wait=True, deferred=False):
    return [kind, timeout if kind in (0, 2) else 0, int(wait) if kind != 3 else 0, int(deferred)]


def stop_config_bytes(policies):
    words = [len(policies), 0, 200_000_000, 0]
    for policy in policies:
        words.extend(policy)
    return struct.pack("<" + str(len(words)) + "Q", *words)


class Original:
    def __init__(self, path):
        path = Path(path).resolve()
        self.receipt = json.loads(path.with_name("receipt.json").read_text())
        if self.receipt["schema"] != "pipecat.hia.controller_custom_oracle.v1":
            raise ValueError("unexpected actual-controller oracle schema")
        if digest(path) != self.receipt["artifact_sha256"]:
            raise ValueError("actual-controller library differs from receipt")
        for relative, expected in self.receipt["original_sources"].items():
            if digest(ROOT / relative) != expected:
                raise ValueError("original custom controller source changed: " + relative)
        for key, relative in {
            "cargo_lock_sha256": "rust/Cargo.lock",
            "adapter_sha256": "hia/tests/controller_custom_oracle.rs",
            "builder_sha256": "hia/tests/build_controller_custom_oracle.py",
        }.items():
            if digest(ROOT / relative) != self.receipt[key]:
                raise ValueError("actual-controller provenance changed: " + relative)
        self.module = C.CDLL(str(path))
        signatures = {
            "cc_oracle_init": ([C.c_void_p, C.c_size_t] * 3, C.c_void_p),
            "cc_oracle_drop": ([C.c_void_p], None),
            "cc_oracle_seed_requests": ([C.c_uint64], None),
            "cc_oracle_next_request": ([], C.c_uint64),
            "cc_oracle_step": ([C.c_void_p, C.c_uint32, C.c_uint32, C.c_void_p, C.c_size_t,
                               C.c_uint64, C.c_uint64, C.c_bool, C.c_uint32, C.POINTER(C.c_uint64)], C.c_uint32),
            "cc_oracle_snapshot": ([C.c_void_p] + [C.POINTER(C.c_uint64)] * 3 + [C.c_void_p], C.c_uint32),
        }
        for name, (arguments, result) in signatures.items():
            function = getattr(self.module, name)
            function.argtypes, function.restype = arguments, result

    def seed(self, value):
        self.module.cc_oracle_seed_requests(value)

    def init(self, config, starts, stops):
        config_raw = b"" if config is None else struct.pack("<5Q", *config)
        start_raw = config_bytes(DEFAULT_STARTS if starts is None else starts)
        stop_raw = stop_config_bytes(stops)
        buffers = [C.create_string_buffer(raw) for raw in (config_raw, start_raw, stop_raw)]
        return self.module.cc_oracle_init(buffers[0], len(config_raw), buffers[1], len(start_raw),
                                          buffers[2], len(stop_raw))

    def snapshot(self, handle):
        state = (C.c_uint64 * 18)()
        starts = (C.c_uint64 * (5 + 5 * 64))()
        stops = (C.c_uint64 * (9 + 20 * 64))()
        text = C.create_string_buffer(64000)
        length = self.module.cc_oracle_snapshot(handle, state, starts, stops, text)
        header, rows, offset = list(starts[:5]), [], 0
        for index in range(header[1]):
            kind, bot, active, deadline, size = starts[5 + index * 5:10 + index * 5]
            accumulated = text.raw[offset:offset + size].decode()
            offset += size
            rows.append([kind, bot, active, deadline, accumulated])
        if offset != length:
            raise ValueError("original start snapshot extent mismatch")
        stop_header = list(stops[:9])
        stop_rows = [list(stops[9 + 20 * index:29 + 20 * index]) for index in range(stop_header[0])]
        return [list(state), [header, rows], [stop_header, stop_rows], self.module.cc_oracle_next_request()]

    def step(self, handle, inputs):
        operation, kind, text, now, argument, emit, reason = inputs
        raw = text.encode()
        buffer = C.create_string_buffer(raw)
        output = (C.c_uint64 * (1 + 4 * 136))()
        status = self.module.cc_oracle_step(handle, operation, kind, buffer, len(raw), now,
                                            argument, emit, reason, output)
        events = [list(output[1 + index * 4:5 + index * 4]) for index in range(output[0])]
        return [status, events]


def input_cases():
    vad, transcription, external = strategy(1), strategy(2, 3), strategy(3)
    minimum = strategy(4, 3, 3)
    wake = strategy(5, timeout=50, phrases=["wake", "hey pipecat", "İ", "Σ", "world"])
    speech = stop_strategy(0, 10)
    analyzer = stop_strategy(1)
    external_stop = stop_strategy(2, 20)
    completion = stop_strategy(3)
    deferred = stop_strategy(0, 0, False, True)
    basic = [step(kind=1, now=1), step(kind=12, now=2), step(kind=5, now=3),
             step(kind=7, text="wake", now=4), step(kind=11, now=5, argument=3),
             step(kind=8, text="one", now=6), step(kind=9, text="one two", now=7),
             step(operation=1, now=10), step(kind=14, now=11),
             step(kind=10, now=12, argument=21), step(kind=6, now=13),
             step(operation=2, now=9), step(kind=8, text="one two three", now=14),
             step(operation=9, now=1000, argument=1), step(operation=1, now=40),
             step(kind=7, text="", now=41), step(kind=3, now=42),
             step(kind=4, now=43), step(operation=7, now=44),
             step(operation=3, now=45, emit=False, reason=7), step(operation=6, now=46),
             step(operation=4, now=47), step(kind=7, text="wake", now=1),
             step(kind=16, now=2), step(operation=5, now=1000),
             step(operation=8), step(kind=7, text="wake"), step(operation=1, now=200)]
    for index, stops in enumerate([[], [speech], [analyzer], [external_stop], [completion],
                                  [speech, analyzer, external_stop, completion],
                                  [completion, external_stop, analyzer, speech]]):
        yield "policy-list-" + str(index), [10, 20, 3, 100, 11], [wake, vad, transcription], stops, basic, 1
    for flags in range(32):
        yield "controller-flags-" + str(flags), [10, 20, 3, 100, flags], [wake, minimum, external, vad, transcription], [
            stop_strategy(0, 10, True, True), stop_strategy(1, 0, True, True), external_stop, completion], basic, 1
    for kind in range(3):
        for wait in (False, True):
            for defer in (False, True):
                timeout = 0 if kind == 0 else 20 if kind == 2 else 0
                yield "policy-kind-%s-wait-%s-deferred-%s" % (kind, wait, defer), [10, 20, 3, 100, 11], [
                    external, vad, transcription], [stop_strategy(kind, timeout, wait, defer), completion], basic, 1

    activation = [step(kind=7, text="words"), step(operation=8), step(operation=1, now=1)]
    yield "deferred-before-immediate-suppresses-event-but-consumes-id", [0, 0, 0, 100, 8], [
        transcription], [deferred, stop_strategy(0, 0, False), completion], activation, 1
    yield "immediate-before-deferred-does-not-consume-id", [0, 0, 0, 100, 8], [
        transcription], [stop_strategy(0, 0, False), deferred, completion], activation, 1
    yield "inference-event-survives-later-watchdog-finalization", [0, 0, 0, 0, 8], [
        transcription], [deferred, completion], activation, 1
    yield "only-first-deferred-request-per-batch", [0, 0, 0, 100, 8], [
        transcription], [deferred] * 64, activation + [step(kind=7, text="revision", now=2)], 1
    yield "correlated-completion-single-use-and-invalid-verdict-clock", [10, 0, 0, 100, 11], [
        transcription], [deferred, completion], [
        step(kind=7, text="words", now=1), step(operation=9, now=999, argument=88),
        step(kind=7, text="revised", now=2), step(operation=9, now=1000, argument=1),
        step(operation=9, now=3, argument=2), step(operation=9, now=1000, argument=2),
        step(kind=7, text="new", now=4), step(operation=9, now=5, argument=3)], 1
    yield "empty-interim-and-final-revoke-request-identity", [10, 0, 0, 100, 11], [
        transcription], [deferred, completion], [
        step(kind=7, text="words", now=1), step(kind=9, text="", now=2),
        step(operation=9, now=999, argument=1), step(kind=7, text="words", now=3),
        step(kind=7, text=" ", now=4), step(operation=9, now=999, argument=2),
        step(kind=7, text="words", now=5), step(kind=1, now=6),
        step(operation=9, now=999, argument=3), step(kind=2, now=7),
        step(operation=9, now=8, argument=4)], 1
    yield "completion-policy-required-for-correlated-verdict", [10, 0, 0, 100, 11], [
        transcription], [deferred], [
        step(kind=7, text="words", now=1), step(operation=9, now=999, argument=1),
        step(kind=16, now=2), step(operation=8), step(operation=1, now=101)], 1
    yield "legacy-uncorrelated-completion-is-explicit-frame", [10, 0, 0, 100, 11], [
        transcription], [completion], [
        step(kind=7, text="words", now=1), step(operation=9, now=999, argument=0),
        step(kind=16, now=2), step(kind=1, now=3), step(kind=7, text="words", now=4),
        step(kind=16, now=5), step(kind=2, now=6), step(kind=16, now=7)], 1
    yield "model-stop-precedes-wake-expiry-in-model-entry", [10, 0, 0, 100, 27], [
        wake, vad, transcription], [stop_strategy(1, 0, False)], [
        step(kind=7, text="wake", now=1), step(kind=1, now=2), step(kind=2, now=3),
        step(operation=2, now=52), step(operation=8)], 1
    yield "advance-wake-expiry-precedes-policy-stop", [10, 0, 0, 100, 11], [
        wake, transcription], [stop_strategy(0, 50, False)], [
        step(kind=7, text="wake", now=1), step(operation=1, now=51)], 1
    yield "adopted-and-proposed-stop-resolvers-ignore-config-default", [10, 0, 0, 100, 15], [
        external], [speech], [step(kind=5), step(kind=7, text="one", now=1),
        step(kind=6, now=2), step(operation=8), step(kind=4, now=3), step(operation=1, now=100)], 1
    yield "external-policy-resolves-stop-with-default-disabled", [10, 0, 0, 100, 8], [
        external], [stop_strategy(2, 20, False)], [step(kind=5),
        step(kind=6, now=2), step(kind=3, now=3), step(kind=4, now=4)], 1
    yield "external-physical-vad-silence-remains-latched", [10, 30, 3, 100, 11], [
        external, transcription], [external_stop], [
        step(kind=5), step(kind=7, text="text", now=1), step(kind=2, now=2),
        step(operation=1, now=40), step(kind=9, text="", now=41),
        step(kind=6, now=42), step(kind=7, text="", now=43), step(operation=1, now=63)], 1
    yield "custom-empty-stops-preserve-only-watchdog", [0, 0, 0, 10, 8], [
        transcription], [], [step(kind=7, text="words"), step(operation=1, now=9),
        step(operation=1, now=10), step(kind=7, text="again", now=11),
        step(operation=3, emit=False, reason=7)], 1
    yield "realtime-removal-and-stop-wait-changes-survive-reset", [10, 20, 3, 100, 11], [
        wake, transcription, vad, minimum], [speech, analyzer, external_stop, completion], basic, 1
    yield "cleanup-splits-three-clocks-and-keeps-counter", [0, 0, 0, 100, 8], [
        wake, transcription], [deferred, completion], [
        step(kind=7, text="wake", now=100), step(operation=5), step(operation=8),
        step(kind=7, text="wake", now=1), step(operation=4), step(operation=8),
        step(kind=7, text="wake", now=1)], 1
    yield "request-id-wrap-including-zero", [0, 0, 0, 100, 8], [
        transcription], [deferred, completion], [
        step(kind=7, text="one"), step(operation=9, now=1, argument=MAX),
        step(kind=7, text="two", now=2), step(operation=9, now=3, argument=0),
        step(kind=7, text="three", now=4), step(operation=9, now=5, argument=1)], MAX
    gates = [strategy(5, timeout=50, phrases=["wake"]) for _ in range(64)]
    yield "sixty-four-start-and-stop-policies", [0, 0, 0, 100, 8], gates, [
        stop_strategy(0, 1, False, True)] * 63 + [completion], [
        *[step(kind=7, text="wake") for _ in range(64)], step(operation=1, now=1),
        step(operation=9, now=2, argument=1), step(operation=1, now=50),
        step(operation=6), step(operation=4), step(operation=8)], 1
    for code in (1, 7, 8, 9):
        yield "detailed-frame-family-" + str(code), [10, 20, 3, 100, 11], [
            vad, transcription], [speech, analyzer, external_stop, completion], [
            step(kind=code | 256, text="words", now=1), step(kind=11, now=2, argument=3),
            step(kind=8 | 256, text="done", now=3), step(operation=2, now=4),
            step(operation=1, now=30)], 1

    rng = random.Random(0x435553544F4D)
    texts = ["", " ", "\u001c", "\u2003", "wake", "hey", "pipecat", "HEYPIPEcat!",
             "one", "one two three", "world", "ı", "Σ", "ς", "ß", "世界", "_go", "noise" * 60]
    for case in range(28):
        starts = []
        for _ in range(rng.randrange(8)):
            kind = rng.randrange(1, 6)
            starts.append(strategy(kind, rng.randrange(8), rng.randrange(5),
                                   rng.choice([1, 7, 50, 200]) if kind == 5 else 0,
                                   rng.choice([["wake"], ["Σ", "world"], ["İ", "世界"]]) if kind == 5 else []))
        stops = []
        for _ in range(rng.randrange(9)):
            kind = rng.randrange(4)
            stops.append(stop_strategy(kind, rng.choice([1, 7, 20, 50]),
                                       bool(rng.randrange(2)), kind != 3 and bool(rng.randrange(2))))
        config = [rng.choice([0, 1, 10, 50]), rng.choice([0, 5, 20, 60]), rng.choice([0, 3, 10]),
                  rng.choice([0, 7, 100, 500]), rng.randrange(32)]
        inputs, now = [], 0
        for _ in range(180):
            now = max(0, now + rng.choice([-5, 0, 1, 2, 5, 9, 20, 50]))
            pick = rng.randrange(100)
            operation = 0 if pick < 60 else 1 if pick < 70 else 2 if pick < 76 else 3 if pick < 80 else (
                4 if pick < 83 else 5 if pick < 86 else 6 if pick < 89 else 7 if pick < 92 else 9 if pick < 98 else 8)
            kind = rng.randrange(17)
            if kind in (1, 7, 8, 9) and rng.randrange(2):
                kind |= 256
            argument = rng.randrange(1, 20) if operation == 9 else rng.choice([0, 1, 7, 21, 60, MAX])
            inputs.append(step(operation, kind, rng.choice(texts), now, argument,
                               bool(rng.randrange(2)), rng.randrange(1, 8)))
        yield "seeded-" + str(case), config, starts, stops, inputs, 1


def collect(original):
    cases = []
    for name, config, starts, stops, inputs, seed in input_cases():
        original.seed(seed)
        handle = original.init(config, starts, stops)
        if not handle:
            raise ValueError("original custom-controller constructor rejected: " + name)
        case = {"name": name, "config": config, "starts": starts, "stops": stops, "seed": seed,
                "initial": original.snapshot(handle), "steps": []}
        try:
            for values in inputs:
                result = original.step(handle, values)
                case["steps"].append([values, result, original.snapshot(handle)])
        finally:
            original.module.cc_oracle_drop(handle)
        cases.append(case)
    interleavings = []
    for seed in [1, MAX]:
        original.seed(seed)
        configurations = [
            {"config": [0, 0, 0, 100, 8], "starts": [strategy(2, 3)],
             "stops": [stop_strategy(0, 0, False, True), stop_strategy(3)]}
            for _ in range(2)]
        handles = [original.init(item["config"], item["starts"], item["stops"]) for item in configurations]
        first, second, third = seed, (seed + 1) & MAX, (seed + 2) & MAX
        actions = [(0, step(kind=7, text="first")), (1, step(kind=7, text="second")),
                   (0, step(operation=9, now=1, argument=second)),
                   (0, step(operation=9, now=1, argument=first)),
                   (1, step(operation=9, now=1, argument=first)),
                   (1, step(operation=9, now=1, argument=second)),
                   (0, step(operation=4)), (0, step(kind=7, text="third")),
                   (0, step(operation=9, now=2, argument=third))]
        case = {"name": "shared-counter-" + str(seed), "seed": seed, "controllers": configurations,
                "initial": [original.snapshot(handle) for handle in handles], "steps": []}
        try:
            for index, values in actions:
                result = original.step(handles[index], values)
                case["steps"].append([index, values, result, [original.snapshot(handle) for handle in handles]])
        finally:
            for handle in handles:
                original.module.cc_oracle_drop(handle)
        interleavings.append(case)
    return {"schema": "pipecat.hia.controller_custom_original_observations.v1",
            "sequences": cases, "interleavings": interleavings}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=HERE / "data/controller_custom_original_golden.json")
    args = parser.parse_args()
    original = Original(args.oracle)
    observations = collect(original)
    raw = json.dumps(observations, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(raw)
    paths = list(original.receipt["original_sources"]) + ["rust/Cargo.lock",
        "hia/tests/controller_custom_oracle.rs", "hia/tests/build_controller_custom_oracle.py",
        "hia/tests/generate_controller_custom_golden.py", "hia/tests/generate_controller_start_golden.py",
        "hia/tests/generate_start_full_golden.py", "hia/tests/build_wake_oracle.py", "hia/tests/wake_oracle.rs",
        "hia/turns/data/unicode16.json", "hia/turns/data/regex_size_profile.json"]
    receipt = {"schema": "pipecat.hia.controller_custom_golden_receipt.v1",
               "golden_sha256": hashlib.sha256(raw).hexdigest(),
               "sources": {path: digest(ROOT / path) for path in paths},
               "oracle_receipt": original.receipt,
               "sequence_count": len(observations["sequences"]),
               "step_count": sum(len(case["steps"]) for case in observations["sequences"]),
               "interleaving_count": len(observations["interleavings"]),
               "interleaving_steps": sum(len(case["steps"]) for case in observations["interleavings"]),
               "expectations": "Actual original controller/stop sources and exact start prefix; no HIA executed while recording",
               "request_identity_profile": "Original atomic counter seeded as a test fixture; all fetch-add and admission code unchanged",
               "wall_clock_profile": "Source VAD timestamps zero; nonzero native delivery delay checked separately"}
    args.output.with_suffix(".receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps({key: receipt[key] for key in ["sequence_count", "step_count", "interleaving_count",
                                                  "interleaving_steps", "golden_sha256"]}))


if __name__ == "__main__":
    main()
