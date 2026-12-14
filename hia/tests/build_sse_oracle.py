#!/usr/bin/env python3
"""Compile the unchanged Rust SSE decoder and retain its execution observations."""
from __future__ import annotations
import argparse
import hashlib
import json
from pathlib import Path
import random
import shutil
import subprocess

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
SOURCE = ROOT / "rust/crates/pipecat-services/src/sse.rs"

def cases():
    corpus = []
    def add(raw=None, limit=4096, chunks=None):
        corpus.append(dict(max_bytes=limit, chunks_hex=[p.hex() for p in (chunks if chunks is not None else [raw])]))
    samples = [
        b"", b"\n", b"\r\n", b"data\n\n", b"data:\n\n", b"data: \n\n",
        b"event:\ndata:\n\n", b"event: first\nevent: second\ndata: hello\n\n",
        b"id: 4\nretry: 100\nevent: thing\n\n",
        b": comment\n: ignored\n\ndata: yes\n\n",
        b"data:  leading\nData: ignored\ndata:no-space\n\n",
        b"data: x\r\ndata: y\r\n\r\ndata: z\r\r",
        "\ufeffevent: 响应\r\ndata: 中文😀\r\ndata:\r\n\r\ndata: fin\n\n".encode(),
        b"\xef\xbb\xbf\r\ndata:\r\n\r\n",
        b"\n\xef\xbb\xbfdata: ignored\n\ndata: actual\n\n",
        b"event: one\nevent:\ndata:\n\n",
        b"data:a\ndata:b\ndata\n\n",
        b"data: x\n", b"event: x\n", b":x\n", b":x", b"\xef",
        b"data: \x00\x01\x7f\n\n", b"data: \xff\n\n",
        b": \xed\xa0\x80\n\n", b"unknown: \xf4\x90\x80\x80\n\n",
        b"data: \xe2\x82\n\n", b"data: \xc0\x80\n\n",
        b"data: ok\n\ndata: \xff\n\n",
    ]
    for raw in samples:
        add(raw)
        add(chunks=[bytes([v]) for v in raw] or [b""])
        for split in range(len(raw) + 1):
            add(chunks=[raw[:split], b"", raw[split:]])
    for limit in range(25):
        for raw in (b"\r\n\n", b"data\n\n", b"data: x\n\n", b":comment\n\n",
                    b"ignored\n", b"\xef\xbb\xbfdata\n\n", b"event:x\ndata:y\n\n",
                    b"data:x\n\ndata:y\n\n", b"data:ok\n\ndata:\xff\n\n"):
            add(raw, limit)
            add(limit=limit, chunks=[bytes([v]) for v in raw])
    for code in range(256):
        add(b"data: " + bytes([code]) + b"\n\n", 32)
        add(b":" + bytes([code]) + b"\n\n", 32)
    rng = random.Random(20261214)
    fields = [b"data", b"event", b"id", b"retry", b"unknown", b"DATA", b""]
    values = [b"", b" ", b"  x", b":", b"a:b", b"\0", "中文".encode(), "😀".encode(), b"x" * 40]
    endings = [b"\n", b"\r", b"\r\n"]
    for _ in range(500):
        raw = (b"\xef\xbb\xbf" if rng.randrange(5) == 0 else b"")
        for _ in range(rng.randrange(1, 16)):
            field = rng.choice(fields)
            value = rng.choice(values)
            raw += field + (b":" + (b" " if rng.randrange(2) else b"") + value
                            if rng.randrange(5) else b"") + rng.choice(endings)
            if rng.randrange(3) == 0: raw += rng.choice(endings)
        if rng.randrange(4) == 0: raw += b"data: pending\xe2"
        chunks, offset = [], 0
        while offset < len(raw):
            n = rng.randrange(1, 18); chunks.append(raw[offset:offset+n]); offset += n
        add(limit=rng.choice([0, 4, 8, 16, 32, 64, 128, 4096]), chunks=chunks or [b""])
    return corpus

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc", default=shutil.which("rustc"))
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--fixture", type=Path)
    args = parser.parse_args()
    if not args.rustc: parser.error("--rustc is required")
    if args.output.exists(): parser.error("--output must be a new directory")
    args.output.mkdir(parents=True)
    bridge = HERE / "sse_oracle.rs"
    before = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in (SOURCE, bridge)}
    binary = args.output / "sse-original"
    command = [args.rustc, "--edition=2021", "-C", "opt-level=2", str(bridge), "-o", str(binary)]
    subprocess.run(command, check=True, capture_output=True, text=True, timeout=120)
    corpus = cases()
    wire = "".join(str(row["max_bytes"]) + " " +
        " ".join(v or "-" for v in row["chunks_hex"]) + "\n" for row in corpus)
    run = subprocess.run([str(binary)], input=wire, text=True, capture_output=True, check=True, timeout=60)
    observations = [json.loads(line) for line in run.stdout.splitlines()]
    if len(observations) != len(corpus): raise RuntimeError("oracle case count mismatch")
    for row, expected in zip(corpus, observations): row.update(expected)
    after = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in (SOURCE, bridge)}
    if after != before: raise RuntimeError("oracle source changed during execution")
    fixture = dict(schema="pipecat.hia.sse-original.v1", source_sha256=before,
        rustc=subprocess.check_output([args.rustc, "--version"], text=True).strip(),
        case_count=len(corpus), cases=corpus, test_only=True,
        unchanged_original_decoder=True, original_feed_errors_discard_current_call_events=True)
    raw = (json.dumps(fixture, sort_keys=True, separators=(",", ":")) + "\n").encode()
    (args.output / "sse_original.json").write_bytes(raw)
    if args.fixture:
        args.fixture.parent.mkdir(parents=True, exist_ok=True)
        args.fixture.write_bytes(raw)
    receipt = dict(schema="pipecat.hia.sse-oracle-build.v1", command=command,
        source_sha256=before, source_unchanged=True, cases=len(corpus),
        binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
        fixture_sha256=hashlib.sha256(raw).hexdigest(), rustc=fixture["rustc"], test_only=True)
    (args.output / "sse-oracle.build.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    print(json.dumps(dict(status="PASS", cases=len(corpus), fixture_sha256=receipt["fixture_sha256"])))

if __name__ == "__main__":
    main()
