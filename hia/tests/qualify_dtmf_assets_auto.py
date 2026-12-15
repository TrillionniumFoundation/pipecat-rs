#!/usr/bin/env python3
"""Compare the optional-bank loader with preserved direct native machine code.

This qualification deliberately renders the complete original 34-case matrix
through both libraries. It is separate from ordinary regression so retaining
the old slow implementation does not erase the production speed improvement.
"""
from __future__ import annotations
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import time
from native import Buffer, HIA_ROOT, load_module
from test_dtmf_assets_native import FIXTURE, PACK_PATH, retained_pcm, retained_specs, samples

DIRECT_SHA256 = 'f2b7eb5e101ad984cf90e8c824b8deec22f88e08cee4c0c01e1cb1af80f080e5'


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=True).encode()


def invoke(lib, raw, key, rate):
    state_bytes = lib.pc_dtmf_asset_state_bytes(rate)
    output_bytes = lib.pc_dtmf_asset_output_bytes(rate)
    pack = Buffer(raw)
    state = Buffer(state_bytes + 13, fill=0x55)
    out = Buffer(output_bytes + 17, fill=0xCC)
    work = Buffer(bytes((i * 29 + 7) % 256 for i in range(112)))
    started, cpu = time.perf_counter(), time.process_time()
    result = lib.pc_dtmf_asset_load(pack.ptr, pack.size, key, rate,
        state.ptr, state.size, out.ptr, out.size, work.ptr, work.size)
    wall, cpu = time.perf_counter() - started, time.process_time() - cpu
    if result != output_bytes or pack.bytes() != raw:
        raise AssertionError(('status/input', key, rate, result, output_bytes))
    for item in (pack, state, out, work):
        item.assert_canaries()
    return dict(status=result, state=state.bytes(), output=out.bytes(), work=work.bytes(),
                wall_seconds=wall, process_cpu_seconds=cpu)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline-hia', required=True, type=Path)
    parser.add_argument('--baseline-build', required=True, type=Path)
    parser.add_argument('--build', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error('--output must not exist')
    spec = importlib.util.spec_from_file_location('dtmf_preserved_native',
        args.baseline_hia / 'tests/native.py')
    previous = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(previous)
    os.environ['PIPECAT_HIA_BUILD_DIR'] = str(args.baseline_build.resolve())
    old = previous.load_module('audio/dtmf_assets')
    if old.hia_receipt['source_sha256'] != DIRECT_SHA256:
        raise ValueError('preserved baseline is not the exact original direct loader')
    os.environ['PIPECAT_HIA_BUILD_DIR'] = str(args.build.resolve())
    new = load_module('audio/dtmf_assets')
    raw = PACK_PATH.read_bytes()
    cases = json.loads(FIXTURE.read_text())['cases']
    if [x['input'] for x in cases] != retained_specs():
        raise ValueError('original retained matrix changed')
    report = dict(schema='pipecat.hia.dtmf-assets-auto-qualification.v1', status='RUNNING',
        platform=platform.platform(), pack_sha256=digest(raw),
        original_fixture_sha256=digest(FIXTURE.read_bytes()),
        recorder_sha256=digest(Path(__file__).read_bytes()),
        baseline_receipt=old.hia_receipt, current_receipt=new.hia_receipt,
        cases=[], all_state_work_output_exact=False)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    def save():
        report['observations_sha256'] = digest(canonical(report['cases']))
        temp = args.output.with_name(args.output.name + '.tmp')
        temp.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
        temp.replace(args.output)
    save()
    try:
        for case in cases:
            params = case['input']
            before = invoke(old, raw, **params)
            after = invoke(new, raw, **params)
            for field in ('status', 'state', 'output', 'work'):
                if before[field] != after[field]:
                    raise AssertionError((params, field, 'old/new native mismatch'))
            pcm = after['output'][:after['status']]
            reference = retained_pcm(case)
            if len(pcm) != len(reference):
                raise AssertionError((params, 'original PCM length'))
            error = max((abs(a-b) for a,b in zip(samples(pcm), samples(reference))), default=0)
            if error > (0 if params['rate'] == 8000 else 1):
                raise AssertionError((params, 'original PCM', error))
            row = dict(input=params, status=after['status'],
                state_bytes=len(after['state']), output_bytes=len(after['output']), work_bytes=len(after['work']),
                state_sha256=digest(before['state']), output_sha256=digest(before['output']),
                work_sha256=digest(before['work']), pcm_sha256=digest(before['output'][:before['status']]),
                original_max_lsb_error=error,
                direct_wall_seconds=before['wall_seconds'], cached_wall_seconds=after['wall_seconds'],
                direct_cpu_seconds=before['process_cpu_seconds'], cached_cpu_seconds=after['process_cpu_seconds'])
            report['cases'].append(row)
            save()
            print(json.dumps(row, sort_keys=True), flush=True)
        report.update(status='PASS', all_state_work_output_exact=True)
        save()
    except BaseException as error:
        report.update(status='FAIL', error=repr(error))
        save()
        raise


if __name__ == '__main__':
    main()
