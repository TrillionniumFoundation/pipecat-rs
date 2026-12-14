#!/usr/bin/env python3
"""Build and execute the selected HIA tree with source-bound evidence."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
HIA = ROOT / 'hia'
# Whole-output PCM controls make the complete execution suite longer than a
# single module. These are wall-clock budgets, not semantic acceptance limits.
STAGE_TIMEOUTS = {'migration': 600, 'build': 600, 'execution': 1200}

def write(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')

def inventory():
    result = {}
    paths = list(HIA.rglob('*')) + list((ROOT / 'rust/crates').glob('*/Cargo.toml'))
    for path in sorted(paths):
        if not path.is_file() or any(part.startswith('.') or part == '__pycache__' for part in path.relative_to(ROOT).parts):
            continue
        result[path.relative_to(ROOT).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result

def tests(output):
    # -I prevents inherited PYTHONPATH from selecting a different test helper.
    sys.path.insert(0, str(HIA / 'tests'))
    suite = unittest.defaultTestLoader.discover(str(HIA / 'tests'), pattern='test_*_native.py')
    with (output / 'tests.log').open('w') as stream:
        result = unittest.TextTestRunner(stream=stream, verbosity=2).run(suite)
    passed = result.wasSuccessful() and not result.skipped and not result.expectedFailures
    report = dict(status='PASS' if passed else 'FAIL', tests_run=result.testsRun,
                  failures=[dict(test=str(t), traceback=trace) for t, trace in result.failures],
                  errors=[dict(test=str(t), traceback=trace) for t, trace in result.errors],
                  skipped=[dict(test=str(t), reason=reason) for t, reason in result.skipped],
                  expected_failures=len(result.expectedFailures))
    write(output / 'tests.json', report)
    return 0 if passed else 1

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--hepta', type=Path, default=os.environ.get('PIPECAT_HEPTA_ROOT'))
    parser.add_argument('--source-tree', help='optional externally identified tested Git tree')
    parser.add_argument('--jobs', type=int, default=4)
    parser.add_argument('--tests-child', action='store_true', help=argparse.SUPPRESS)
    args = parser.parse_args()
    output = args.output.absolute()
    if args.tests_child:
        return tests(output)
    if not args.hepta:
        parser.error('set PIPECAT_HEPTA_ROOT or --hepta')
    if output.exists() or output.is_symlink() or output.is_relative_to(HIA):
        parser.error('--output must be a new directory outside hia/')
    if not 1 <= args.jobs <= 32:
        parser.error('--jobs must be in 1..32')
    output.mkdir(parents=True)
    started = time.monotonic()
    before = inventory()
    write(output / 'source_hashes.json', before)
    env = dict(os.environ, PIPECAT_HEPTA_ROOT=str(args.hepta.resolve()),
               PIPECAT_HIA_BUILD_DIR=str(output / 'native'), PYTHONDONTWRITEBYTECODE='1')
    commands = [[sys.executable, '-I', '-B', str(HIA / 'tools/check_migration.py'),
                 '--root', str(ROOT), '--output', str(output / 'migration-check.json')],
                [sys.executable, '-I', '-B', str(HIA / 'tools/build.py'),
                 '--hepta', str(args.hepta.resolve()), '--output', str(output / 'native'),
                 '--jobs', str(args.jobs)],
                [sys.executable, '-I', '-B', str(Path(__file__).resolve()),
                 '--tests-child', '--output', str(output)]]
    codes = []
    for label, command in zip(('migration', 'build', 'execution'), commands):
        with (output / (label + '.stdout.log')).open('wb') as out, (output / (label + '.stderr.log')).open('wb') as err:
            try:
                process = subprocess.run(command, cwd=ROOT, env=env, stdout=out, stderr=err, timeout=STAGE_TIMEOUTS[label])
                code = process.returncode
            except subprocess.TimeoutExpired:
                code = 124
        codes.append(code)
        if code:
            break
    after = inventory()
    unchanged = before == after
    migration = json.loads((output / 'migration-check.json').read_text()) if (output / 'migration-check.json').is_file() else {}
    build = json.loads((output / 'native/build.json').read_text()) if (output / 'native/build.json').is_file() else {}
    test_report = json.loads((output / 'tests.json').read_text()) if (output / 'tests.json').is_file() else {}
    passed = (codes == [0, 0, 0] and unchanged and migration.get('status') == 'PASS'
              and build.get('status') == 'PASS' and test_report.get('status') == 'PASS')
    report = dict(schema='pipecat.hia.validation.v1', status='PASS' if passed else 'FAIL',
                  source_tree=args.source_tree, source_unchanged=unchanged, source_files=before,
                  target=platform.platform(), python=sys.version.split()[0],
                  compiler=build.get('compiler'), tests_run=test_report.get('tests_run', 0),
                  migration_status=migration.get('status', 'FAIL'),
                  migration_registration_consistency_only=True,
                  module_count=len(build.get('modules', [])),
                  modules=[dict(module=m['module'], source_sha256=m.get('source_sha256'),
                                inputs=m.get('inputs'), exports=m.get('exports'),
                                shared_sha256=m.get('artifacts', {}).get('shared', {}).get('artifact_sha256'))
                           for m in build.get('modules', [])],
                  command_returncodes=codes, command_timeouts_seconds=STAGE_TIMEOUTS,
                  elapsed_seconds=round(time.monotonic() - started, 3),
                  hosted_build_and_test_driver=True, whole_project_rewritten=False,
                  live_provider_device_acceptance=False)
    write(output / 'validation.json', report)
    print(json.dumps({key: report[key] for key in ('status', 'module_count', 'tests_run', 'source_unchanged', 'elapsed_seconds')}))
    if not passed:
        print('See migration-check.json, migration/build/execution logs and tests.json in ' + str(output), file=sys.stderr)
    return 0 if passed else 1

if __name__ == '__main__':
    raise SystemExit(main())

