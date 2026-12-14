#!/usr/bin/env python3
"""Qualify the exact PCM16 multiplier inside the full cached audio conversion.

This test-only command compares preserved pre-change native artifacts with the
current source-bound build, complete original Rust functions, and retained Rust
fixtures. It times complete 500 ms DTMF conversions, including pack verification
and phase-bank rebuilding. No host code implements production audio arithmetic.
"""
from __future__ import annotations
import argparse
import array
import ctypes as C
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import random
import statistics
import sys
import tempfile
import time

from native import Buffer, HIA_ROOT, load_module
import build_sinc_cached_oracle as sinc_original
import build_dtmf_assets_oracle as asset_original
from test_sinc_cached_native import controls, pcm
from test_dtmf_assets_native import retained_specs, retained_pcm

BASELINE_COMMIT = "396c74aaadce1367289b7940938495bfa1da0780"
BASELINE = {
    "audio/sinc_cached": {
        "source_sha256": "bcbd3a909d514499b39544cfbfb95f47c0d57952abb4eb7495d6602840cbd2d2",
        "abi_sha256": "e5f65c8bc7c1ac416d5c41ebe331dd97247cf97adf60c06c799dc37fd01e88be",
        "assembled_source_sha256": "623f338422a31241cdcd44a9738cd9b0c20285a98084bda4963534b5578ae23d",
    },
    "audio/dtmf_assets_cached": {
        "source_sha256": "e0816aedc2f0e41158c73c54827a0a1f8588d133c5160a89a2090e06e0486ad9",
        "abi_sha256": "90ee21e62de9ad5b14280aee320df17c253d3f12bb11f32efe3b676032e1c6d1",
        "assembled_source_sha256": "980d1d4d0ef882b772a8887416861ee2c07df1ec6d6c8827f061e2b36e6ce3d9",
    },
}
ERROR, EXTENT, FILL = 0x80000000, 1 << 20, 0xD3
HERE = Path(__file__).resolve().parent

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def check(condition, message):
    if not condition:
        raise AssertionError(message)

def copy_bytes(source, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(source.read_bytes())

def load_baseline(build, old_source, scratch):
    """Use the ordinary source-bound loader on an independently pinned snapshot.

    Only the two changed historical files come from --baseline-hia. Every
    unchanged production dependency and the loader/build/lock are copied from
    the current checkout and checked against the old receipt before loading.
    The normal loader still checks ABI, complete assembled source, lock, native
    claims, signatures, and artifact digest. It is never relaxed or patched.
    """
    snapshot = Path(scratch) / "hia"
    for rel in ("tests/native.py", "tools/build.py", "toolchain.lock.json"):
        copy_bytes(HIA_ROOT / rel, snapshot / rel)
    seen = {}
    for name, expected in BASELINE.items():
        stem = build / name
        receipt = json.loads(stem.with_suffix(".build.json").read_text())
        for key, value in expected.items():
            check(receipt.get(key) == value, (name, key, "historical identity"))
        check(digest(stem.with_suffix(".source.hia")) ==
              expected["assembled_source_sha256"], (name, "assembled snapshot"))
        for item in receipt["inputs"]:
            module = item["module"]
            check(all(p.isidentifier() and p.isascii() for p in Path(module).parts)
                  and not Path(module).is_absolute(), "unsafe historical module")
            check(module not in seen or seen[module] == item,
                  (module, "inconsistent historical dependency"))
            seen[module] = item
            for suffix, key in ((".hia", "source_sha256"), (".abi.json", "abi_sha256")):
                base = old_source if module == "audio/sinc_cached" else HIA_ROOT
                path = base / (module + suffix)
                check(digest(path) == item[key], (module, key, "historical input drift"))
                copy_bytes(path, snapshot / (module + suffix))
    spec = importlib.util.spec_from_file_location(
        "sinc_pcm16_historical_native", snapshot / "tests/native.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    previous = os.environ.get("PIPECAT_HIA_BUILD_DIR")
    os.environ["PIPECAT_HIA_BUILD_DIR"] = str(build)
    try:
        libraries = {name: module.load_module(name) for name in BASELINE}
    finally:
        if previous is None:
            os.environ.pop("PIPECAT_HIA_BUILD_DIR", None)
        else:
            os.environ["PIPECAT_HIA_BUILD_DIR"] = previous
    return libraries

def identity(lib):
    report = lib.hia_receipt
    return dict(source_sha256=report["source_sha256"],
                abi_sha256=report["abi_sha256"],
                assembled_source_sha256=report["assembled_source_sha256"],
                inputs=report["inputs"], compiler=report["compiler"],
                artifact_sha256=digest(lib.hia_artifact),
                artifact=str(lib.hia_artifact))

def sample_delta(actual, expected):
    check(len(actual) == len(expected) and len(actual) % 2 == 0, "PCM extent mismatch")
    a, b = array.array("h"), array.array("h")
    a.frombytes(actual); b.frombytes(expected)
    if sys.byteorder != "little":
        a.byteswap(); b.byteswap()
    delta = max((abs(x-y) for x, y in zip(a, b)), default=0)
    check(delta <= 1, ("original Rust PCM error exceeds qualified 1 LSB", delta))
    return delta

class Qualification:
    def __init__(self, old, new, sinc_oracle, asset_oracle):
        self.old, self.new = old, new
        self.sinc_oracle, self.asset_oracle = sinc_oracle, asset_oracle
        self.pack_bytes = (HIA_ROOT / "audio/assets/dtmf.pack").read_bytes()
        self.counts = dict(sinc_pairs=0, asset_pairs=0, exact_old_new_pcm_bytes=0,
                           live_original_calls=0, live_original_samples=0,
                           retained_original_cases=0, retained_original_samples=0,
                           max_original_pcm_lsb_error=0, atomic_rejection_pairs=0)

    def original(self, actual, expected, retained=False):
        delta = sample_delta(actual, expected)
        field = "retained_original_samples" if retained else "live_original_samples"
        self.counts[field] += len(actual) // 2
        self.counts["max_original_pcm_lsb_error"] = max(
            self.counts["max_original_pcm_lsb_error"], delta)
        if retained:
            self.counts["retained_original_cases"] += 1
        else:
            self.counts["live_original_calls"] += 1

    def sinc(self, raw, config, *, cache_size=None, capacity=None, expected=None,
             retained=None):
        name = "audio/sinc_cached"
        needed = self.new[name].pc_sinc_cached_output_bytes(len(raw), *config)
        plan = self.new[name].pc_sinc_cached_cache_bytes(*config[:2])
        check(self.old[name].pc_sinc_cached_output_bytes(len(raw), *config) == needed,
              "output planning changed")
        check(self.old[name].pc_sinc_cached_cache_bytes(*config[:2]) == plan,
              "cache planning changed")
        if expected is None:
            expected = needed
        if capacity is None:
            capacity = (needed if needed < ERROR else 0) + 13
        if cache_size is None:
            cache_size = (plan if plan < ERROR else 0) + 11
        source = Buffer(raw)
        initial = bytes((i * 37 + 19) % 256 for i in range(cache_size))
        results = []
        for libraries in (self.old, self.new):
            cache, out = Buffer(initial), Buffer(capacity, fill=FILL)
            status = libraries[name].pc_sinc_cached_resample(
                source.ptr, source.size, *config, cache.ptr, cache.size, out.ptr, out.size)
            check(status == expected, ("sinc status", config, status, expected))
            if status < ERROR:
                used = plan if status and 0 < plan < ERROR and cache_size >= plan else 0
                check(cache.bytes()[used:] == initial[used:], "cache tail changed")
                check(out.bytes()[status:] == bytes([FILL]) * (capacity-status),
                      "output tail changed")
            else:
                check(cache.bytes() == initial and out.bytes() == bytes([FILL]) * capacity,
                      "rejection changed mutable ranges")
            for buffer in (source, cache, out):
                buffer.assert_canaries()
            check(source.bytes() == raw, "source mutated")
            results.append((status, out.bytes(), cache.bytes()))
        check(results[0] == results[1], ("historical/new complete sinc buffers differ", config))
        status, out, _ = results[1]
        self.counts["sinc_pairs"] += 1
        if status >= ERROR:
            self.counts["atomic_rejection_pairs"] += 1
        other = Buffer(capacity, fill=FILL)
        answer = self.sinc_oracle.oracle_sinc_cached_resample(
            source.ptr, source.size, *config, other.ptr, other.size)
        check(answer == status, ("live original status", config, answer, status))
        if status < ERROR:
            self.original(out[:status], other.bytes()[:answer])
            self.counts["exact_old_new_pcm_bytes"] += status
            if retained is not None:
                self.original(out[:status], retained, retained=True)
        else:
            check(other.bytes() == bytes([FILL]) * capacity, "original rejection wrote output")
            self.counts["live_original_calls"] += 1
        check(other.bytes()[answer:] == bytes([FILL]) * (capacity-answer)
              if answer < ERROR else True, "original output tail changed")
        source.assert_canaries(); other.assert_canaries()

    def asset_state(self, libraries, key, rate):
        lib = libraries["audio/dtmf_assets_cached"]
        plan = lib.pc_dtmf_asset_cache_bytes(rate)
        needed = lib.pc_dtmf_asset_output_bytes(rate)
        check(plan < ERROR and needed <= EXTENT, "benchmark requires admitted resource")
        initial_cache = bytes((i * 19 + 3) % 256 for i in range(plan + 13))
        initial_out = bytes([FILL]) * (needed + 17)
        initial_work = bytes((i * 27 + 11) % 256 for i in range(113))
        return dict(lib=lib, key=key, rate=rate, needed=needed, plan=plan,
                    pack=Buffer(self.pack_bytes), cache=Buffer(initial_cache),
                    out=Buffer(initial_out), work=Buffer(initial_work),
                    initial=(initial_cache, initial_out, initial_work))

    def asset_call(self, state):
        # Allocation and explicit scratch reset are outside both measured clocks.
        for name, raw in zip(("cache", "out", "work"), state["initial"]):
            C.memmove(state[name].ptr, raw, len(raw))
        pack, cache, out, work = (state[name] for name in ("pack", "cache", "out", "work"))
        wall0, cpu0 = time.perf_counter_ns(), time.process_time_ns()
        status = state["lib"].pc_dtmf_asset_load_cached(
            pack.ptr, pack.size, state["key"], state["rate"],
            cache.ptr, cache.size, out.ptr, out.size, work.ptr, work.size)
        cpu1, wall1 = time.process_time_ns(), time.perf_counter_ns()
        check(status == state["needed"], ("resource status", status, state["needed"]))
        check(pack.bytes() == self.pack_bytes, "resource pack mutated")
        check(cache.bytes()[state["plan"]:] == state["initial"][0][state["plan"]:],
              "resource cache tail changed")
        check(out.bytes()[status:] == state["initial"][1][status:], "resource output tail changed")
        check(work.bytes() == state["initial"][2], "resource work range changed")
        for buffer in (pack, cache, out, work):
            buffer.assert_canaries()
        return dict(wall_seconds=(wall1-wall0)/1e9, cpu_seconds=(cpu1-cpu0)/1e9), (
            status, out.bytes(), cache.bytes(), work.bytes())

    def asset_pair(self, key, rate, *, retained=None):
        states = [self.asset_state(libs, key, rate) for libs in (self.old, self.new)]
        check(states[0]["needed"] == states[1]["needed"] and
              states[0]["plan"] == states[1]["plan"], "resource planning changed")
        results = [self.asset_call(state)[1] for state in states]
        check(results[0] == results[1], ("historical/new complete asset buffers differ", key, rate))
        status, output, _, _ = results[1]
        other = Buffer(status + 17, fill=FILL)
        answer = self.asset_oracle.oracle_dtmf_asset_load(key, rate, other.ptr, other.size)
        check(answer == status, "original asset status")
        self.original(output[:status], other.bytes()[:answer])
        if retained is not None:
            self.original(output[:status], retained, retained=True)
        check(other.bytes()[answer:] == bytes([FILL]) * 17, "original asset tail changed")
        other.assert_canaries()
        self.counts["asset_pairs"] += 1
        self.counts["exact_old_new_pcm_bytes"] += status

    def qualify(self):
        rows = controls()
        check(len(rows) == 120, "mandatory full-buffer inventory changed")
        for row in rows:
            raw = b"".join(bytes.fromhex(step.get("input", "")) for step in row["steps"])
            expected = b"".join(bytes.fromhex(step["output"]) for step in row["steps"])
            self.sinc(raw, tuple(row["config"]), retained=expected)
        rng = random.Random(0x16CA04ED)
        configs = [(8000,16000,1), (16000,8000,2), (44100,48000,3),
                   (48000,44100,1), (8000,8001,2), (0xffffffff,0xfffffffe,1),
                   (64,1,3), (1,64,2)]
        for config in configs:
            raw = pcm([rng.randrange(-32768,32768) for _ in range(39*config[2])])
            plan = self.new["audio/sinc_cached"].pc_sinc_cached_cache_bytes(*config[:2])
            for size in sorted({0, 1, max(0, plan-1), plan+11}):
                self.sinc(raw, config, cache_size=size)
        for index in range(24):
            i, o = [(8000,16000), (48000,8000), (44100,48000),
                    (48000,22050), (7999,8000), (7,11)][index % 6]
            c = 1 + index % 4
            raw = pcm([rng.randrange(-32768,32768) for _ in range((index+1)*c)])
            self.sinc(raw, (i,o,c))
        for raw, config in [(b"", (0,0,0)), (b"", (8000,0,0)),
                            (b"", (8000,0,1)), (b"", (1,65,1)),
                            (b"", (65,1,1)), (b"", (8000,16000,65)),
                            (b"x", (8000,16000,1)), (b"xx", (8000,16000,2))]:
            self.sinc(raw, config)
        raw = pcm([111,-222]*30)
        for config in [(8000,16000,2), (8000,8001,2), (8000,8000,2)]:
            needed = self.new["audio/sinc_cached"].pc_sinc_cached_output_bytes(len(raw), *config)
            for size in (0,4096):
                self.sinc(raw, config, capacity=needed-1, cache_size=size, expected=ERROR+2)
        self.sinc(b"", (44100,48000,64), cache_size=4096, capacity=0)
        self.sinc(pcm([311]), (64,1,1), cache_size=4096, capacity=0)
        self.sinc(bytes(range(256))*(EXTENT//256), (12345,12345,64),
                  capacity=EXTENT, cache_size=73)
        self.sinc(pcm([12345]*8192), (1,64,1), capacity=EXTENT)
        fixture = json.loads((HERE / "data/dtmf_assets_original.json").read_text())
        check(fixture["schema"] == "pipecat.hia.dtmf-assets-original.v1" and
              fixture["original_sources"] == asset_original.source_hashes() and
              fixture["adapter_sha256"] == digest(asset_original.ADAPTER) and
              fixture["builder_sha256"] == digest(asset_original.__file__) and
              fixture["pack_sha256"] == hashlib.sha256(self.pack_bytes).hexdigest() and
              [r["input"] for r in fixture["cases"]] == retained_specs() and
              fixture["oracle_receipt"]["original_sources"] == fixture["original_sources"] and
              fixture["oracle_receipt"]["production_dependency"] is False and
              fixture["oracle_receipt"]["rust_release"] == asset_original.RELEASE,
              "retained original resource provenance changed")
        check(len(fixture["cases"]) == 34, "mandatory asset inventory changed")
        for row in fixture["cases"]:
            self.asset_pair(row["input"]["key"], row["input"]["rate"], retained=retained_pcm(row))
        return dict(self.counts, complete_output_cache_work_and_status_equal=True,
                    all_input_readonly_and_external_canaries_intact=True)

    def benchmark(self, repeats):
        result = []
        for rate in (16000,48000,512000):
            states = {key:self.asset_state(libs,0,rate)
                      for key,libs in (("old",self.old),("new",self.new))}
            # Each side performs a complete untimed warm-up with a fresh bank.
            warm = {key:self.asset_call(state)[1] for key,state in states.items()}
            check(warm["old"] == warm["new"], "warmup complete resource mismatch")
            observations = []
            for index in range(repeats):
                order = ["old","new"] if index % 2 == 0 else ["new","old"]
                samples, outputs = {}, {}
                for key in order:
                    samples[key], outputs[key] = self.asset_call(states[key])
                check(outputs["old"] == outputs["new"], "timed complete resource mismatch")
                observations.append(dict(pair=index+1, order=order, **samples,
                                         complete_buffers_equal=True))
            output = warm["new"][1][:states["new"]["needed"]]
            original = Buffer(len(output) + 17, fill=FILL)
            status = self.asset_oracle.oracle_dtmf_asset_load(0,rate,original.ptr,original.size)
            check(status == len(output), "timed resource original status")
            maximum = sample_delta(output,original.bytes()[:status])
            check(original.bytes()[status:] == bytes([FILL])*17, "timed original tail")
            original.assert_canaries()
            old_median = statistics.median(row["old"]["wall_seconds"] for row in observations)
            new_median = statistics.median(row["new"]["wall_seconds"] for row in observations)
            result.append(dict(input_rate_hz=8000, output_rate_hz=rate, channels=1,
                input_frames=4000, input_duration_seconds=0.5,
                output_bytes=states["new"]["needed"], bank_bytes=states["new"]["plan"],
                observations=observations, old_wall_median_seconds=old_median,
                new_wall_median_seconds=new_median,
                old_cpu_median_seconds=statistics.median(r["old"]["cpu_seconds"] for r in observations),
                new_cpu_median_seconds=statistics.median(r["new"]["cpu_seconds"] for r in observations),
                old_over_new_wall_ratio=old_median/new_median,
                new_wall_over_audio_duration=new_median/0.5,
                live_original_max_pcm_lsb_error=maximum,
                output_sha256=hashlib.sha256(output).hexdigest()))
        return result

def machine():
    cpu = "unknown"
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            cpu = line.split(":",1)[1].strip(); break
    return dict(cpu=cpu, platform=platform.platform(), libc=list(platform.libc_ver()),
                python=sys.version, logical_cpus=os.cpu_count(),
                allowed_cpus=sorted(os.sched_getaffinity(0)), load_average=list(os.getloadavg()))

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-build", type=Path, required=True)
    parser.add_argument("--baseline-hia", type=Path, required=True,
                        help="historical HIA root containing the two unmodified sinc_cached files")
    parser.add_argument("--new-build", type=Path, required=True)
    parser.add_argument("--sinc-oracle", type=Path, required=True)
    parser.add_argument("--asset-oracle", type=Path, required=True)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    check(3 <= args.repeats <= 20, "each rate requires 3..20 alternating pairs")
    check(not args.output.exists(), "qualification output must be new")
    start_machine = machine()
    os.environ["PIPECAT_HIA_BUILD_DIR"] = str(args.new_build.resolve(strict=True))
    new = {name:load_module(name) for name in BASELINE}
    sinc_oracle, asset_oracle = sinc_original.load(args.sinc_oracle), asset_original.load(args.asset_oracle)
    with tempfile.TemporaryDirectory(prefix="sinc-pcm16-historical-") as scratch:
        old = load_baseline(args.baseline_build.resolve(strict=True),
                            args.baseline_hia.resolve(strict=True), scratch)
        identities = {key:{name:identity(lib) for name,lib in libraries.items()}
                      for key,libraries in (("old",old),("new",new))}
        qualification = Qualification(old,new,sinc_oracle,asset_oracle)
        started = time.perf_counter()
        checks = qualification.qualify()
        qualification_seconds = time.perf_counter()-started
        print(json.dumps(dict(qualification="PASS", elapsed_seconds=qualification_seconds, **checks)),
              flush=True)
        observations = qualification.benchmark(args.repeats)
    report = dict(schema="pipecat.hia.sinc-cached-pcm16-qualification.v1", status="PASS",
        baseline_commit=BASELINE_COMMIT, baseline_build=str(args.baseline_build.resolve()),
        new_build=str(args.new_build.resolve()), script_sha256=digest(__file__),
        native_loader_sha256=digest(HIA_ROOT/"tests/native.py"),
        build_driver_sha256=digest(HIA_ROOT/"tools/build.py"), identities=identities,
        oracle_receipts=dict(sinc=sinc_oracle.receipt,assets=asset_oracle.receipt),
        fixture_sha256={name:digest(HERE/"data"/name) for name in
                        ("sinc_original_golden.json","dtmf_assets_original.json")},
        pack_sha256=hashlib.sha256(qualification.pack_bytes).hexdigest(),
        qualification=checks, qualification_seconds=qualification_seconds,
        benchmark=dict(method="Complete pc_dtmf_asset_load_cached: pack verification, bank rebuild, PCM render; allocation and reset outside clocks",
            key=0, repeats_per_rate=args.repeats, warmups_per_version_per_rate=1,
            clock="perf_counter_ns wall and process_time_ns CPU",
            source_duration_seconds=0.5, observations=observations,
            latency_scope="This machine and finite whole-buffer resource workloads only; no all-profile real-time or streaming claim"),
        machine_before=start_machine, machine_after=machine(),
        production_host_audio_arithmetic=False)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    print(json.dumps(dict(status="PASS", output=str(args.output),
                         summary=[dict(output_rate_hz=r["output_rate_hz"],
                            old_seconds=r["old_wall_median_seconds"],
                            new_seconds=r["new_wall_median_seconds"],
                            speedup=r["old_over_new_wall_ratio"])
                            for r in observations])),flush=True)

if __name__ == "__main__":
    main()
