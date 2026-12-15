#!/usr/bin/env python3
"""Build and execute the selected HIA tree with source-bound evidence."""
from __future__ import annotations
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import ctypes
import hashlib
import json
import os
from pathlib import Path
import platform
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
HIA = ROOT / 'hia'
# Whole-output PCM controls make the complete execution suite longer than a
# single module. These are wall-clock budgets, not semantic acceptance limits.
STAGE_TIMEOUTS = {'migration': 600, 'build': 600, 'execution': 1200}
PR_SET_PDEATHSIG = 1
PR_SET_CHILD_SUBREAPER = 36

def write(path, value):
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')
    temporary.replace(path)

def inventory():
    result = {}
    paths = list(HIA.rglob('*')) + list((ROOT / 'rust/crates').glob('*/Cargo.toml'))
    for path in sorted(paths):
        if not path.is_file() or any(part.startswith('.') or part == '__pycache__' for part in path.relative_to(ROOT).parts):
            continue
        result[path.relative_to(ROOT).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result

def test_files():
    root = HIA / 'tests'
    return sorted(path.relative_to(root).as_posix()
                  for path in root.rglob('test_*_native.py')
                  if path.is_file() and not any(part.startswith('.') or part == '__pycache__'
                                               for part in path.relative_to(root).parts))


def test_one(output, filename):
    if filename not in test_files():
        raise ValueError('test module must be a discovered native test file')
    # -I prevents inherited PYTHONPATH from selecting a different test helper.
    sys.path.insert(0, str(HIA / 'tests'))
    # Import precisely this module. A basename discovery pattern also selects
    # same-named modules below it, duplicating tests when packages are present.
    name = '.'.join(Path(filename).with_suffix('').parts)
    suite = unittest.TestLoader().loadTestsFromName(name)
    module = sys.modules.get(name)
    if module is not None and Path(module.__file__).resolve() != (HIA / 'tests' / filename).resolve():
        raise ValueError('test import selected a different source file')
    with (output / 'tests.log').open('w') as stream:
        result = unittest.TextTestRunner(stream=stream, verbosity=2).run(suite)
    passed = result.testsRun > 0 and result.wasSuccessful() and not result.skipped and not result.expectedFailures
    report = dict(status='PASS' if passed else 'FAIL', tests_run=result.testsRun,
                  failures=[dict(test=str(t), traceback=trace) for t, trace in result.failures],
                  errors=[dict(test=str(t), traceback=trace) for t, trace in result.errors],
                  skipped=[dict(test=str(t), reason=reason) for t, reason in result.skipped],
                  expected_failures=len(result.expectedFailures),
                  unexpected_successes=[str(t) for t in result.unexpectedSuccesses], module=filename)
    write(output / 'tests.json', report)
    return 0 if passed else 1


def merge_reports(expected, reports, *, final):
    """Require every discovered module exactly once, including failed imports."""
    names = [row['module'] for row in reports]
    complete = len(names) == len(set(names)) and sorted(names) == sorted(expected)
    passed = (final and complete and bool(expected)
              and all(row.get('status') == 'PASS' and row.get('returncode') == 0
                      and row.get('tests_run', 0) > 0 and not row.get('skipped')
                      and not row.get('expected_failures') and not row.get('errors')
                      and not row.get('failures') and not row.get('unexpected_successes') for row in reports))
    return dict(status=('PASS' if passed else 'FAIL') if final else 'RUNNING',
                tests_run=sum(row.get('tests_run', 0) for row in reports),
                failures=[item for row in reports for item in row.get('failures', [])],
                errors=[item for row in reports for item in row.get('errors', [])],
                skipped=[item for row in reports for item in row.get('skipped', [])],
                expected_failures=sum(row.get('expected_failures', 0) for row in reports),
                unexpected_successes=[item for row in reports for item in row.get('unexpected_successes', [])],
                module_inventory_complete=complete, modules_expected=expected,
                modules=sorted(reports, key=lambda row: row['module']))


def tests(output, jobs=4, filename=None):
    if filename is not None:
        return test_one(output, filename)
    expected = test_files()
    workers = min(jobs, max(1, len(expected)))
    directory = output / 'test-modules'
    directory.mkdir()

    def execute(module):
        target = directory / Path(module).with_suffix('')
        target.mkdir(parents=True)
        command = [sys.executable, '-I', '-B', str(Path(__file__).resolve()),
                   '--tests-child', '--test-module', module, '--output', str(target)]
        started = time.monotonic()
        with (target / 'stdout.log').open('wb') as out, (target / 'stderr.log').open('wb') as err:
            # All workers belong to the execution-stage supervisor and its one
            # unchanged absolute deadline. No worker gets a fresh stage budget.
            process = subprocess.run(command, cwd=ROOT, stdout=out, stderr=err)
        try:
            report = json.loads((target / 'tests.json').read_text())
            if report.get('module') != module:
                raise ValueError('test report module differs')
        except (OSError, ValueError) as error:
            report = dict(status='FAIL', module=module, tests_run=0, failures=[],
                          errors=[dict(test=module, traceback='missing or invalid worker report: ' + str(error))],
                          skipped=[], expected_failures=0)
        report.update(returncode=process.returncode, elapsed_seconds=round(time.monotonic() - started, 3))
        return report

    reports = []
    write(output / 'tests.json', dict(merge_reports(expected, reports, final=False), workers=workers))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(execute, module) for module in expected]
        for future in as_completed(futures):
            reports.append(future.result())
            write(output / 'tests.json', dict(merge_reports(expected, reports, final=False), workers=workers))
    report = dict(merge_reports(expected, reports, final=True), workers=workers)
    with (output / 'tests.log').open('w') as combined:
        for module in expected:
            target = directory / Path(module).with_suffix('')
            combined.write('\n=== ' + module + ' ===\n')
            for name in ('tests.log', 'stdout.log', 'stderr.log'):
                path = target / name
                if path.is_file():
                    combined.write(path.read_text(errors='replace'))
    write(output / 'tests.json', report)
    return 0 if report['status'] == 'PASS' else 1


def stage_owner(path, parent, deadline, timeout, command):
    """A private Linux subreaper owns exactly one stage, across session changes.

    Only this process calls waitpid or sends signals to its direct children.
    Their PIDs cannot be reused until we reap them. Killing a parent causes its
    remaining descendants to be adopted here, even after setsid/double-fork.
    No inherited process group or unrelated PID is signalled. On kernels that
    omit the direct-child file, /proc stat is used only to select our own PPID.
    """
    cancelled = 0
    process = None
    timed_out = False
    error = None
    configured = False
    reaped = 0
    term_sent = kill_sent = 0
    children_file = Path('/proc/self/task') / str(os.getpid()) / 'children'

    def cancel(signum, _frame):
        nonlocal cancelled
        cancelled = cancelled or signum

    def children():
        try:
            return [int(pid) for pid in children_file.read_text().split()]
        except FileNotFoundError:
            # Some Linux sandboxes omit task/<tid>/children. The private owner
            # is single-threaded; its own unreaped child PIDs still cannot be
            # reused between this PPID check and the subsequent signal.
            result = []
            for entry in Path('/proc').iterdir():
                if not entry.name.isdecimal():
                    continue
                try:
                    fields = (entry / 'stat').read_text().rsplit(')', 1)[1].split()
                except (FileNotFoundError, PermissionError, ProcessLookupError):
                    continue
                if int(fields[1]) == os.getpid():
                    result.append(int(entry.name))
            return result

    def reap():
        nonlocal reaped
        while True:
            try:
                pid, status = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return
            if not pid:
                return
            reaped += 1
            if process is not None and pid == process.pid:
                process.returncode = os.waitstatus_to_exitcode(status)

    for signum in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(signum, cancel)
    try:
        # Set both controls before starting the command. The parent check also
        # covers a caller that died before PR_SET_PDEATHSIG was installed.
        if not sys.platform.startswith('linux'):
            raise RuntimeError('stage ownership requires Linux child-subreaper support')
        libc = ctypes.CDLL(None, use_errno=True)
        libc.prctl.argtypes = [ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong,
                               ctypes.c_ulong, ctypes.c_ulong]
        libc.prctl.restype = ctypes.c_int
        for option, value in ((PR_SET_CHILD_SUBREAPER, 1), (PR_SET_PDEATHSIG, signal.SIGTERM)):
            if libc.prctl(option, value, 0, 0, 0):
                raise OSError(ctypes.get_errno(), 'cannot establish stage process ownership')
        children()  # Refuse before spawning if the direct-child view is absent.
        configured = True
        if os.getppid() != parent:
            cancelled = signal.SIGTERM
        if not cancelled and time.monotonic() < deadline:
            process = subprocess.Popen(command)
        while process is not None and process.returncode is None and not cancelled:
            if time.monotonic() >= deadline:
                timed_out = True
                break
            reap()
            if process.returncode is None:
                time.sleep(min(.02, max(0, deadline - time.monotonic())))
        if process is None and not cancelled:
            timed_out = True
    except Exception as failure:
        error = type(failure).__name__ + ': ' + str(failure)

    # Always clean up, including normal/nonzero leader exit and cancellation.
    # Keep the previous 1s TERM + 2s KILL grace; it is not a renewed stage budget.
    cleanup_started = time.monotonic()
    residual = 0
    complete = False
    remaining = []
    try:
        reap()
        remaining = children()
        if process is not None and process.returncode is not None and not timed_out and not cancelled:
            residual = len(remaining)
        for signum, grace in ((signal.SIGTERM, 1), (signal.SIGKILL, 2)):
            cleanup_deadline = time.monotonic() + grace
            signalled = set()
            while True:
                reap()
                remaining = children()
                if not remaining:
                    complete = True
                    break
                for pid in remaining:
                    if pid not in signalled:
                        try:
                            os.kill(pid, signum)
                        except ProcessLookupError:
                            pass
                        else:
                            if signum == signal.SIGTERM:
                                term_sent += 1
                            else:
                                kill_sent += 1
                        signalled.add(pid)
                if time.monotonic() >= cleanup_deadline:
                    break
                time.sleep(.01)
            if complete:
                break
        reap()
        remaining = children()
        complete = not remaining
    except Exception as failure:
        error = (error + '; ' if error else '') + 'cleanup: ' + type(failure).__name__ + ': ' + str(failure)
    leader_code = process.returncode if process is not None else None
    code = 124 if timed_out else 128 + cancelled if cancelled else leader_code
    if code is None or (code == 0 and (residual or not complete or error)):
        code = 125
    owner = dict(supervisor_pid=os.getpid(), process_group=os.getpgrp(),
                 leader_pid=process.pid if process is not None else None,
                 timed_out=timed_out, cancelled_signal=cancelled,
                 leader_returncode=leader_code,
                 leader_reaped=process is not None and leader_code is not None,
                 deadline_seconds=timeout, child_subreaper=configured,
                 parent_death_signal=int(signal.SIGTERM) if configured else None, cleanup_complete=complete,
                 unexpected_owned_children=residual, remaining_owned_children=remaining,
                 reaped_children=reaped, cleanup_term_sent=term_sent,
                 cleanup_kill_sent=kill_sent,
                 cleanup_elapsed_seconds=round(time.monotonic() - cleanup_started, 3),
                 owner_error=error)
    write(path, dict(schema='pipecat.hia.stage-owner.v1', returncode=code, owner=owner))
    return 0 if code == 0 else 1


def run_stage(command, *, cwd, env, stdout, stderr, timeout):
    """Delegate one absolute deadline and all descendants to a private owner."""
    deadline = time.monotonic() + timeout
    process = None
    cancelled = 0

    def cancel(signum, _frame):
        nonlocal cancelled
        cancelled = cancelled or signum
        if process is not None:
            try:
                process.send_signal(signum)
            except ProcessLookupError:
                pass

    handlers = {}
    with tempfile.TemporaryDirectory(prefix='pipecat-stage-owner-') as directory:
        path = Path(directory) / 'owner.json'
        try:
            if threading.current_thread() is threading.main_thread():
                for signum in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
                    handlers[signum] = signal.signal(signum, cancel)
            process = subprocess.Popen(
                [sys.executable, '-I', '-B', str(Path(__file__).resolve()), '_stage-owner',
                 str(path), str(os.getpid()), str(deadline), str(timeout), *command],
                cwd=cwd, env=env, stdout=stdout, stderr=stderr, start_new_session=True)
            if cancelled:
                process.send_signal(cancelled)
            # The owner enforces the supplied deadline, then reaps the entire
            # tree. The caller must not kill that reaper while it is cleaning.
            process.wait()
        except BaseException:
            if process is not None and process.poll() is None:
                process.terminate()
                process.wait()
            raise
        finally:
            for signum, handler in handlers.items():
                signal.signal(signum, handler)
        try:
            report = json.loads(path.read_text())
            code, owner = report['returncode'], report['owner']
            if (report.get('schema') != 'pipecat.hia.stage-owner.v1'
                    or owner['supervisor_pid'] != process.pid
                    or not isinstance(code, int)
                    or process.returncode != (0 if code == 0 else 1)):
                raise ValueError('stage owner report differs from its process')
        except (OSError, ValueError, KeyError, TypeError) as failure:
            return 125, dict(supervisor_pid=process.pid, timed_out=False,
                             cleanup_complete=False, leader_reaped=False,
                             deadline_seconds=timeout,
                             owner_error='missing or invalid stage owner report: ' + str(failure))
        if cancelled and code == 0:
            code = 128 + cancelled
        return code, owner

def main():
    if len(sys.argv) >= 7 and sys.argv[1] == '_stage-owner':
        return stage_owner(Path(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4]),
                           float(sys.argv[5]), sys.argv[6:])
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--hepta', type=Path, default=os.environ.get('PIPECAT_HEPTA_ROOT'))
    parser.add_argument('--source-tree', help='optional externally identified tested Git tree')
    parser.add_argument('--jobs', type=int, default=4)
    parser.add_argument('--test-jobs', type=int, default=4,
                        help='isolated test-file workers sharing the execution deadline (1..16)')
    parser.add_argument('--tests-child', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--test-module', help=argparse.SUPPRESS)
    args = parser.parse_args()
    output = args.output.absolute()
    if args.tests_child:
        return tests(output, args.test_jobs, args.test_module)
    if not args.hepta:
        parser.error('set PIPECAT_HEPTA_ROOT or --hepta')
    if output.exists() or output.is_symlink() or output.is_relative_to(HIA):
        parser.error('--output must be a new directory outside hia/')
    if not 1 <= args.jobs <= 32:
        parser.error('--jobs must be in 1..32')
    if not 1 <= args.test_jobs <= 16:
        parser.error('--test-jobs must be in 1..16')
    if args.test_module is not None:
        parser.error('--test-module is internal to an isolated test worker')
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
                 '--tests-child', '--test-jobs', str(args.test_jobs), '--output', str(output)]]
    codes = []
    stage_owners = []
    for label, command in zip(('migration', 'build', 'execution'), commands):
        with (output / (label + '.stdout.log')).open('wb') as out, (output / (label + '.stderr.log')).open('wb') as err:
            code, owner = run_stage(command, cwd=ROOT, env=env, stdout=out, stderr=err,
                                    timeout=STAGE_TIMEOUTS[label])
        stage_owners.append(dict(stage=label, **owner))
        codes.append(code)
        if code:
            break
    after = inventory()
    unchanged = before == after
    migration = json.loads((output / 'migration-check.json').read_text()) if (output / 'migration-check.json').is_file() else {}
    build = json.loads((output / 'native/build.json').read_text()) if (output / 'native/build.json').is_file() else {}
    test_report = json.loads((output / 'tests.json').read_text()) if (output / 'tests.json').is_file() else {}
    passed = (codes == [0, 0, 0] and unchanged and migration.get('status') == 'PASS'
              and build.get('status') == 'PASS' and test_report.get('status') == 'PASS'
              and all(row.get('cleanup_complete') is True and row.get('leader_reaped') is True
                      and not row.get('unexpected_owned_children') and not row.get('owner_error')
                      for row in stage_owners))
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
                  stage_owners=stage_owners, test_workers=test_report.get('workers'),
                  test_module_inventory_complete=test_report.get('module_inventory_complete', False),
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

