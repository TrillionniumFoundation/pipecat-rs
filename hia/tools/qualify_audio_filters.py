#!/usr/bin/env python3
"""Execute source-bound static audio filters against independent G.711 vectors."""
from __future__ import annotations
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import random
import selectors
import signal
import struct
import subprocess
import sys
import time

from build import json_bytes, load_json, module_inputs, write_new
from build_audio_filters import FILTERS, HIA, admit_cold, checkout_identity, ordinary, sha

CAPACITY = 1 << 20
FIXTURES = HIA.parent / "rust/crates/pipecat-audio/tests/fixtures"

def pipe_run(executable, data):
    """Exercise real pipe fragmentation/backpressure with bounded ownership."""
    started = time.monotonic()
    process = subprocess.Popen([str(executable)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, env={"PATH": ""}, start_new_session=True, close_fds=True)
    result = {"stdout": bytearray(), "stderr": bytearray()}
    writes, reads, written = [], [], 0
    deadline = started + 15
    try:
        for stream in (process.stdin, process.stdout):
            fcntl.fcntl(stream.fileno(), fcntl.F_SETPIPE_SZ, 4096)
        pipe_sizes = [fcntl.fcntl(stream.fileno(), fcntl.F_GETPIPE_SZ)
                      for stream in (process.stdin, process.stdout)]
        with selectors.DefaultSelector() as selector:
            for stream, event, name in ((process.stdin, selectors.EVENT_WRITE, "stdin"),
                    (process.stdout, selectors.EVENT_READ, "stdout"),
                    (process.stderr, selectors.EVENT_READ, "stderr")):
                os.set_blocking(stream.fileno(), False)
                selector.register(stream, event, name)
            while selector.get_map():
                if time.monotonic() >= deadline:
                    raise TimeoutError("audio filter pipe lifetime exceeded 15 seconds")
                for key, _ in selector.select(min(0.05, max(0, deadline - time.monotonic()))):
                    stream, name = key.fileobj, key.data
                    if name == "stdin":
                        if written == len(data):
                            selector.unregister(stream)
                            stream.close()
                            continue
                        count = (17, 101, 4093, 1, 512)[len(writes) % 5]
                        try:
                            sent = os.write(stream.fileno(), data[written:written + count])
                        except BlockingIOError:
                            continue
                        if sent <= 0:
                            raise ValueError("unexpected closed filter input")
                        written += sent
                        writes.append(sent)
                    else:
                        try:
                            part = os.read(stream.fileno(), 257 if name == "stdout" else 1024)
                        except BlockingIOError:
                            continue
                        if part:
                            result[name].extend(part)
                            if len(result[name]) > (CAPACITY if name == "stdout" else 65536):
                                raise ValueError("filter exceeded its output bound")
                            if name == "stdout":
                                reads.append(len(part))
                        else:
                            selector.unregister(stream)
                            stream.close()
        code = process.wait(timeout=max(0.001, deadline - time.monotonic()))
        if code != 0 or result["stderr"] or written != len(data):
            raise ValueError("fragmented pipe process failed")
        return bytes(result["stdout"]), {
            "returncode": code, "stdin_bytes": written, "parent_write_calls": len(writes),
            "parent_read_calls": len(reads), "pipe_capacities": pipe_sizes,
            "environment_PATH": "", "elapsed_seconds": time.monotonic() - started,
            "child_short_write_syscalls_observed": False,
            "parent_fragmentation_and_backpressure_exercised": True,
        }
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=3)
        for stream in (process.stdin, process.stdout, process.stderr):
            if not stream.closed:
                stream.close()

def broken_pipe(executable, ignore_sigpipe):
    process = subprocess.Popen([str(executable)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, env={"PATH": ""}, start_new_session=True, close_fds=True,
        restore_signals=not ignore_sigpipe)
    try:
        process.stdout.close()
        process.stdin.write(b"\x01\x02")
        process.stdin.close()
        code = process.wait(timeout=15)
        error = process.stderr.read(65537)
        expected = 4 if ignore_sigpipe else -signal.SIGPIPE
        if code != expected or error:
            raise ValueError("broken pipe differs from explicit inherited signal disposition")
        return {"returncode": code, "inherited_SIGPIPE": "ignored" if ignore_sigpipe else "default"}
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=3)
        for stream in (process.stdin, process.stdout, process.stderr):
            if not stream.closed:
                stream.close()

def qualify(hepta, build_dir, output):
    identity, expected_source = checkout_identity(hepta)
    build_dir = build_dir.resolve(strict=True)
    build_raw = ordinary(build_dir / "audio-filters.build.json")
    report = load_json(build_raw)
    if report.get("status") != "NATIVE_EMITTED" or report.get("compiler") != identity:
        raise ValueError("source-bound static filter build required")
    cold_root, _, cold = admit_cold(Path(report["cold"]["report"]), expected_source)
    if cold != report["cold"]:
        raise ValueError("cold qualification differs from the build")
    _, inputs = module_inputs(HIA / "audio/filters.hia", HIA)
    if inputs != report["inputs"]:
        raise ValueError("audio source/ABI differs from the build")
    output = output.absolute()
    if output.exists() or output.is_symlink():
        raise ValueError("qualification output must be new")
    output.mkdir(parents=True, mode=0o700)
    sys.path.insert(0, str(cold_root))
    from tools.qualify_hia_selfhost_cli import execute, inspect_executable
    rows, fixture_hashes, inspected = [], {}, {}
    source_snapshots = {}
    for codec in ("ulaw", "alaw"):
        for name in (codec + "-encode.bin", codec + "-decode.pcm"):
            raw = ordinary(FIXTURES / name)
            fixture_hashes[name] = sha(raw)
            source_snapshots[FIXTURES / name] = raw

    def observe(name, executable, data, expected=b"", status=0, **options):
        receipt, actual = execute(output, name, executable, data, **options)
        if (receipt.get("returncode") != status or receipt.get("cleanup", {}).get("complete") is not True
                or receipt.get("timed_out") is not False or receipt.get("stderr_hex") != ""
                or actual != expected):
            raise AssertionError({"case": name, "receipt": receipt,
                "expected_status": status, "expected_sha256": sha(expected), "actual_sha256": sha(actual)})
        rows.append({"case": name, "input_bytes": len(data), "input_sha256": sha(data),
            "output_bytes": len(actual), "output_sha256": sha(actual),
            "expected_sha256": sha(expected), "exit": status, "mode": options.get("mode", "ordinary"),
            "executable_sha256": receipt["executable_sha256"],
            "owned_cleanup_complete": True, "native_execution": receipt["native_execution"]})

    complete_pcm = struct.pack("<65536h", *range(-32768, 32768))
    rng = random.Random(0x504346494C544552)
    if {row["operation"] for row in report["filters"]} != set(FILTERS) or len(report["filters"]) != 4:
        raise ValueError("filter inventory differs")
    for row in report["filters"]:
        operation = row["operation"]
        name = operation.replace("_", "-")
        if row["executable"] != name:
            raise ValueError("filter executable must have its fixed basename")
        executable = build_dir / name
        image = ordinary(executable)
        inspection = inspect_executable(image)
        if inspection != row["inspection"] or sha(image) != row["native_compilation"]["produced_sha256"]:
            raise ValueError("executable changed after its build")
        inspected[name] = inspection
        source_snapshots[executable] = image
        codec = "ulaw" if "ulaw" in operation else "alaw"
        encode = operation.startswith("pcm_to_")
        table = source_snapshots[FIXTURES / (codec + ("-encode.bin" if encode else "-decode.pcm"))]
        def expected_for(data):
            if encode:
                return bytes(table[x[0] + 32768] for x in struct.iter_unpack("<h", data))
            return b"".join(table[2*x:2*x+2] for x in data)
        all_input = complete_pcm if encode else bytes(range(256))
        observe(name + "-codebook", executable, all_input, table)
        observe(name + "-empty", executable, b"")
        count = 8 if encode else 2048
        observe(name + "-exact-extent", executable, all_input * count, table * count)
        for size in (2, 18, 254, 2050, 16384):
            data = rng.randbytes(size)
            observe(name + "-random-" + str(size), executable, data, expected_for(data))
        if encode:
            for size in (1, 3, CAPACITY - 1):
                observe(name + "-odd-" + str(size), executable, b"\x07" * size, status=2)
        else:
            for size in (CAPACITY // 2 + 1, CAPACITY):
                observe(name + "-short-output-" + str(size), executable, b"\x07" * size, status=3)
        observe(name + "-input-overflow", executable, b"\x07" * (CAPACITY + 1), status=3)
        observe(name + "-argument", executable, b"", status=64, arguments=["unexpected"])
        for mode in ("closed-stdin", "full-stdout", "mmap-failure"):
            observe(name + "-" + mode, executable, b"\x01\x02", status=4, mode=mode)
        data = rng.randbytes(65536)
        actual, pipe_receipt = pipe_run(executable, data)
        expected = expected_for(data)
        if actual != expected:
            raise AssertionError(name + " fragmented pipe bytes differ")
        rows.append({"case": name + "-fragmented-pipe", "input_bytes": len(data),
            "input_sha256": sha(data), "output_bytes": len(actual), "output_sha256": sha(actual),
            "expected_sha256": sha(expected), "exit": 0, "pipe": pipe_receipt})
        for ignore in (False, True):
            rows.append({"case": name + "-broken-pipe-" + str(ignore),
                "signal_control": broken_pipe(executable, ignore)})

    if any(ordinary(path) != raw for path, raw in source_snapshots.items()):
        raise ValueError("native executable or independent fixture changed during qualification")
    if ordinary(build_dir / "audio-filters.build.json") != build_raw:
        raise ValueError("build receipt changed during qualification")
    if module_inputs(HIA / "audio/filters.hia", HIA)[1] != inputs:
        raise ValueError("source changed during qualification")
    result = {"schema": "pipecat.hia.audio-filters-qualification.v1", "status": "PASS",
        "build_sha256": sha(build_raw), "compiler": identity, "cold": cold,
        "input_sources": inputs, "executables": inspected, "fixtures": fixture_hashes,
        "fixture_provenance": "tracked complete CPython 3.12.14 audioop G.711 codebooks",
        "observations": rows, "cases": len(rows),
        "claims": {"actual_static_ELF_executed": True, "runtime_libc": False,
            "runtime_Python": False, "codebook_comparisons_exact": True,
            "complete_input_collected_before_transform": True,
            "incremental_audio_latency_qualified": False,
            "queued_worker_replaced": False, "production_activated": False,
            "whole_project_rewritten": False}}
    write_new(output / "audio-filters.qualification.json", json_bytes(result))
    return result

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hepta", type=Path, required=True)
    parser.add_argument("--build", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = qualify(args.hepta, args.build, args.output)
    print(json.dumps({"status": result["status"], "cases": result["cases"],
        "output": str(args.output.absolute()), "filters": list(result["executables"])}, sort_keys=True))

if __name__ == "__main__":
    main()
