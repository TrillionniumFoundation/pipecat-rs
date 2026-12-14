#!/usr/bin/env python3
"""Observe actual original Rust resampling; this recorder never imports or loads HIA."""
from __future__ import annotations
import argparse
import ctypes as C
import hashlib
import json
import math
from pathlib import Path
import random
import struct
from build_sinc_oracle import ADAPTER, ROOT, digest, load, source_hashes

HERE = Path(__file__).resolve().parent
DATA = HERE / "data/sinc_original_golden.json"
RECEIPT = HERE / "data/sinc_original_golden.receipt.json"
MASK = (1 << 64) - 1


def bits(value):
    return struct.unpack("<Q", struct.pack("<d", value))[0]


def float_value(value):
    return struct.unpack("<d", struct.pack("<Q", value))[0]


def round_cases():
    for integer in range(-32768, 32768):
        middle = integer + 0.5
        for value in (middle, math.nextafter(middle, -math.inf), math.nextafter(middle, math.inf)):
            yield bits(value)
    for value in [0.0, -0.0, math.inf, -math.inf]:
        yield bits(value)
    yield 0x7ff8000000000001
    yield 0xfff8000000000001


def trig_cases():
    values = [bits(-105 + 210 * index / 10000) for index in range(10001)]
    rng = random.Random(0x51ACF64)
    values.extend(bits(rng.uniform(-105, 105)) for _ in range(1024))
    for count in range(-66, 67):
        value = count * math.pi / 2
        values.extend(bits(x) for x in (value, math.nextafter(value, -math.inf),
                                        math.nextafter(value, math.inf)))
    values.extend([0, 1, 2, 0x000fffffffffffff, 0x0010000000000000])
    values.extend([1 << 63, (1 << 63) | 1, (1 << 63) | 2])
    return sorted(set(values))


def pcm(samples):
    return struct.pack("<" + "h" * len(samples), *samples)


def chunks(raw, sizes):
    at = index = 0
    result = []
    while at < len(raw):
        size = sizes[index % len(sizes)]
        result.append({"op": "process", "input": raw[at:at + size].hex()})
        at += size
        index += 1
    if not result:
        result.append({"op": "process", "input": ""})
    return result


def complete(label, config, raw, sizes=(1 << 20,), metadata=None):
    return dict(label=label, config=list(config),
                steps=chunks(raw, sizes) + [{"op": "flush"}, {"op": "flush"}],
                metadata=metadata or {})


def cases():
    result = []
    rates = [(8000, 16000), (16000, 8000), (44100, 48000), (48000, 22050),
             (48000, 8000), (8000, 48000), (44100, 16000), (48000, 48000),
             (1, 1), (1, 64), (64, 1), (4294967295, 4294967294),
             (4294967294, 4294967295), (4294967295, 67108864),
             (67108864, 4294967295)]
    for index, (input_rate, output_rate) in enumerate(rates):
        channels = 1 + index % 2
        frames = 7 if output_rate > 16 * input_rate else 173
        rng = random.Random(0x51AC000 + index)
        raw = pcm([rng.randrange(-32768, 32768) for _ in range(frames * channels)])
        result.append(complete("random-rates-" + str(index), (input_rate, output_rate, channels),
                               raw, (1, 3, 127, 320, 1023), {"family": "random", "frames": frames}))
    for input_rate, output_rate in [(8000, 16000), (16000, 8000), (44100, 48000),
                                    (48000, 22050), (16000, 16000)]:
        rng = random.Random(input_rate + output_rate)
        raw = pcm([rng.randrange(-32768, 32768) for _ in range(73 * 2)])
        result.append(complete("chunk-reference-%d-%d" % (input_rate, output_rate),
                               (input_rate, output_rate, 2), raw,
                               metadata={"family": "chunk", "frames": 73}))
    for input_rate, output_rate in [(8000, 48000), (48000, 8000), (44100, 16000)]:
        for value in [-32768, -10000, 0, 10000, 32767]:
            result.append(complete("dc-%d-%d-%d" % (input_rate, output_rate, value),
                                   (input_rate, output_rate, 1), pcm([value] * 37), (3, 31, 7),
                                   {"family": "dc", "sample": value, "frames": 37}))
    for input_rate, output_rate in [(8000, 16000), (16000, 8000), (48000, 22050)]:
        for frames in range(20):
            values = [((i * 1709) % 65536) - 32768 for i in range(frames)]
            result.append(complete("short-%d-%d-%d" % (input_rate, output_rate, frames),
                                   (input_rate, output_rate, 1), pcm(values),
                                   metadata={"family": "short", "frames": frames}))
    for input_rate, output_rate in [(1, 64), (64, 1)]:
        for frames in [0, 1, 2, 31, 32, 33, 63, 64, 65] if input_rate == 64 else [0, 1, 2]:
            result.append(complete("ratio-edge-%d-%d-%d" % (input_rate, output_rate, frames),
                                   (input_rate, output_rate, 1), pcm([32767] * frames),
                                   metadata={"family": "dc", "sample": 32767, "frames": frames}))
    for input_rate, output_rate in [(8000, 48000), (48000, 8000), (44100, 48000)]:
        frames = 97
        values = [0] * (frames * 3)
        values[0] = 32767
        values[(frames // 2) * 3 + 1] = -32768
        values[(frames - 1) * 3 + 2] = 32767
        result.append(complete("impulse-%d-%d" % (input_rate, output_rate),
                               (input_rate, output_rate, 3), pcm(values), (1, 127, 3, 320),
                               {"family": "impulse", "frames": frames}))
        alternating = [32767 if i % 2 else -32768 for i in range(frames * 2)]
        result.append(complete("fullscale-%d-%d" % (input_rate, output_rate),
                               (input_rate, output_rate, 2), pcm(alternating), (3, 127, 320),
                               {"family": "fullscale", "frames": frames}))
    for input_rate, output_rate in [(44100, 48000), (48000, 8000), (16000, 16000)]:
        channels = 64
        values = [((frame * 1361 + ch * 503) % 65536) - 32768
                  for frame in range(9) for ch in range(channels)]
        result.append(complete("channels64-%d-%d" % (input_rate, output_rate),
                               (input_rate, output_rate, channels), pcm(values), (127, 1, 255),
                               {"family": "channels", "frames": 9}))
    for input_rate, output_rate, channels in [(8000, 16000, 2), (48000, 8000, 3),
                                              (16000, 16000, 2), (16000, 16000, 64)]:
        frame = pcm([value * 97 - 16000 for value in range(channels)])
        result.append(dict(
            label="lifecycle-%d-%d-%d" % (input_rate, output_rate, channels),
            config=[input_rate, output_rate, channels], metadata={"family": "lifecycle"},
            steps=[{"op": "flush"}, {"op": "process", "input": frame[:-1].hex()},
                   {"op": "process", "input": ""}, {"op": "flush"},
                   {"op": "process", "input": frame[-1:].hex()}, {"op": "flush"},
                   {"op": "process", "input": (frame * 83).hex()}, {"op": "reset"},
                   {"op": "flush"}, {"op": "process", "input": frame[:1].hex()},
                   {"op": "reset"}, {"op": "process", "input": (frame * 3).hex()},
                   {"op": "flush"}, {"op": "reset"}]))
    for input_rate, output_rate, frequency, frames, family in [
            (48000, 8000, 10000, 4800, "alias"),
            (48000, 8000, 1000, 2400, "passband"),
            (8000, 48000, 1000, 400, "passband"),
            (44100, 16000, 1000, 2205, "passband")]:
        values = [int(round(10000 * math.sin(2 * math.pi * frequency * i / input_rate)))
                  for i in range(frames)]
        result.append(complete("%s-%d-%d" % (family, input_rate, output_rate),
                               (input_rate, output_rate, 1), pcm(values), (643, 127, 1023),
                               {"family": family, "frequency": frequency, "amplitude": 10000,
                                "frames": frames}))
    return result


def admissions():
    return [(i, o, c) for i, o in [(0, 0), (0, 8000), (8000, 0), (1, 65),
                                  (65, 1), (1, 64), (64, 1), (8000, 16000),
                                  (4294967295, 67108863), (4294967295, 67108864),
                                  (67108863, 4294967295), (67108864, 4294967295),
                                  (4294967295, 4294967295)]
            for c in [0, 1, 2, 64, 65, 32767, 32768, 65535]]


def snapshot(library, state):
    output = C.create_string_buffer(1048576)
    count = library.oracle_sinc_snapshot(state, output, len(output))
    if count & 0x80000000:
        raise ValueError("oracle snapshot failed")
    return output.raw[:count]


def observe_case(library, definition):
    state = library.oracle_sinc_new(*definition["config"])
    if not state:
        raise ValueError("oracle admission failed: " + definition["label"])
    result = dict(definition)
    result["initial"] = snapshot(library, state).hex()
    output = C.create_string_buffer(1048576)
    records = []
    try:
        for step in definition["steps"]:
            row = dict(step)
            if step["op"] == "process":
                raw = bytes.fromhex(step["input"])
                source = C.create_string_buffer(raw)
                status = library.oracle_sinc_process(state, source, len(raw), output, len(output))
            elif step["op"] == "flush":
                status = library.oracle_sinc_flush(state, output, len(output))
            elif step["op"] == "reset":
                library.oracle_sinc_reset(state)
                status = 0
            else:
                raise ValueError("unknown case operation")
            row["status"] = status
            row["output"] = output.raw[:status].hex() if status < 0x80000000 and step["op"] != "reset" else ""
            row["snapshot"] = snapshot(library, state).hex()
            records.append(row)
    finally:
        library.oracle_sinc_drop(state)
    result["steps"] = records
    return result


def record(library):
    trig = [[f"{value:016x}", f"{library.oracle_sinc_sin(value):016x}",
             f"{library.oracle_sinc_cos(value):016x}"] for value in trig_cases()]
    round_input, round_output = hashlib.sha256(), hashlib.sha256()
    round_count = 0
    for value in round_cases():
        round_input.update(struct.pack("<Q", value))
        round_output.update(struct.pack("<h", library.oracle_sinc_round(value)))
        round_count += 1
    return dict(schema="pipecat.hia.sinc-original-golden.v1",
                admissions=[[*config, library.oracle_sinc_admission(*config)] for config in admissions()],
                cases=[observe_case(library, definition) for definition in cases()],
                trig=trig,
                round=dict(count=round_count, input_sha256=round_input.hexdigest(),
                           output_sha256=round_output.hexdigest()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=DATA)
    parser.add_argument("--receipt", type=Path, default=RECEIPT)
    args = parser.parse_args()
    library = load(args.oracle)
    observed = record(library)
    args.output.write_text(json.dumps(observed, indent=2, sort_keys=True) + "\n")
    receipt = dict(schema="pipecat.hia.sinc-original-golden-receipt.v1",
                   golden_sha256=digest(args.output), original_sources=source_hashes(),
                   adapter_sha256=digest(ADAPTER), builder_sha256=digest(HERE / "build_sinc_oracle.py"),
                   recorder_sha256=digest(__file__), oracle=library.receipt,
                   case_count=len(observed["cases"]),
                   step_count=sum(len(case["steps"]) for case in observed["cases"]),
                   trig_count=len(observed["trig"]), round_count=observed["round"]["count"],
                   evidence="Actual original Rust execution only; no HIA module is imported or loaded while recording")
    args.receipt.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    print(json.dumps({key: receipt[key] for key in ("golden_sha256", "case_count", "step_count", "trig_count", "round_count")}))


if __name__ == "__main__":
    main()

