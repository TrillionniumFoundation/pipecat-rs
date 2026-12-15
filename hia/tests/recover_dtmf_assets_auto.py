#!/usr/bin/env python3
"""Recover completed native observations, then execute every remaining whole case."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import qualify_dtmf_assets_auto as r


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ('partial', 'baseline-hia', 'baseline-build', 'build', 'output'):
        p.add_argument('--' + name, required=True, type=Path)
    a = p.parse_args()
    if a.output.exists(): p.error('--output must be new')
    partial = a.partial.read_bytes(); report = json.loads(partial)
    count = len(report['cases']); specs = r.retained_specs()
    if (report.get('schema') != 'pipecat.hia.dtmf-assets-auto-qualification.v1'
            or report.get('status') != 'RUNNING' or report.get('all_state_work_output_exact') is not False
            or 'recovery' in report or not 0 < count < len(specs)
            or [x['input'] for x in report['cases']] != specs[:count]
            or report['observations_sha256'] != r.digest(r.canonical(report['cases']))
            or report['recorder_sha256'] != r.digest(Path(r.__file__).read_bytes())):
        raise ValueError('partial observations or recorder identity changed')
    pack = r.PACK_PATH.read_bytes()
    if (report['pack_sha256'] != r.digest(pack)
            or report['original_fixture_sha256'] != r.digest(r.FIXTURE.read_bytes())):
        raise ValueError('original controls changed')
    spec = importlib.util.spec_from_file_location('dtmf_recovered_direct', a.baseline_hia / 'tests/native.py')
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    os.environ['PIPECAT_HIA_BUILD_DIR'] = str(a.baseline_build.resolve())
    old = module.load_module('audio/dtmf_assets')
    os.environ['PIPECAT_HIA_BUILD_DIR'] = str(a.build.resolve())
    new = r.load_module('audio/dtmf_assets')
    if (old.hia_receipt != report['baseline_receipt'] or new.hia_receipt != report['current_receipt']
            or old.hia_receipt['source_sha256'] != r.DIRECT_SHA256):
        raise ValueError('source-bound native artifact changed')
    report['recovery'] = dict(schema='pipecat.hia.dtmf-assets-auto-recovery.v1',
        recorder_sha256=r.digest(Path(__file__).read_bytes()), partial_sha256=r.digest(partial),
        completed_cases=count, prefix_observations_sha256=report['observations_sha256'],
        reason='execution service invalidated the original process ID')
    def save():
        report['observations_sha256'] = r.digest(r.canonical(report['cases']))
        temporary = a.output.with_name(a.output.name + '.tmp')
        temporary.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
        temporary.replace(a.output)
    save()
    complete(report, old, new, pack, count, save)


def complete(report, old, new, pack, count, save):
    cases = json.loads(r.FIXTURE.read_text())['cases']
    try:
        for case in cases[count:]:
            params = case['input']
            before = r.invoke(old, pack, **params)
            after = r.invoke(new, pack, **params)
            for field in ('status', 'state', 'output', 'work'):
                if before[field] != after[field]:
                    raise AssertionError((params, field, 'native mismatch'))
            pcm = after['output'][:after['status']]; reference = r.retained_pcm(case)
            if len(pcm) != len(reference): raise AssertionError((params, 'original PCM length'))
            error = max((abs(x-y) for x,y in zip(r.samples(pcm), r.samples(reference))), default=0)
            if error > (0 if params['rate'] == 8000 else 1):
                raise AssertionError((params, 'original PCM', error))
            row = dict(input=params, status=after['status'],
                state_bytes=len(after['state']), output_bytes=len(after['output']), work_bytes=len(after['work']),
                state_sha256=r.digest(before['state']), output_sha256=r.digest(before['output']),
                work_sha256=r.digest(before['work']), pcm_sha256=r.digest(before['output'][:before['status']]),
                original_max_lsb_error=error,
                direct_wall_seconds=before['wall_seconds'], cached_wall_seconds=after['wall_seconds'],
                direct_cpu_seconds=before['process_cpu_seconds'], cached_cpu_seconds=after['process_cpu_seconds'])
            report['cases'].append(row); save()
            print(json.dumps(row, sort_keys=True), flush=True)
        report.update(status='PASS', all_state_work_output_exact=True); save()
    except BaseException as error:
        report.update(status='FAIL', error=repr(error)); save(); raise


if __name__ == '__main__': main()
