"""Execution-driver gates: complete discovery, failure retention and child cleanup."""
from __future__ import annotations
import copy
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

PATH = Path(__file__).resolve().parents[1] / 'tools/verify.py'
spec = importlib.util.spec_from_file_location('pipecat_verifier_under_test', PATH)
verify = importlib.util.module_from_spec(spec); spec.loader.exec_module(verify)


def passing(name, count=2):
    return dict(module=name, status='PASS', returncode=0, tests_run=count,
                failures=[], errors=[], skipped=[], expected_failures=0)


def running(pid):
    try:
        return Path('/proc', str(pid), 'stat').read_text().rsplit(')', 1)[1].split()[0] != 'Z'
    except FileNotFoundError:
        return False


def marker_child(marker, *, ignore_term=True):
    """Publish readiness only after the signal disposition is installed."""
    return ('import json,os,pathlib,signal,time\n'
            + ('signal.signal(signal.SIGTERM,signal.SIG_IGN)\n' if ignore_term else '')
            + 'pathlib.Path(' + repr(str(marker)) + ').write_text(json.dumps({"child":os.getpid(),'
              '"parent":os.getppid(),"group":os.getpgrp()}))\n'
              'time.sleep(30)\n')


def import_verifier():
    return ('import importlib.util,os,sys\n'
            's=importlib.util.spec_from_file_location("stage_under_test",' + repr(str(PATH)) + ')\n'
            'v=importlib.util.module_from_spec(s);s.loader.exec_module(v)\n')


class VerifierTests(unittest.TestCase):
    def wait_marker(self, marker):
        deadline = time.monotonic() + 5
        while not marker.is_file() and time.monotonic() < deadline:
            time.sleep(.01)
        self.assertTrue(marker.is_file(), 'child never became ready')
        return json.loads(marker.read_text())

    def assert_stopped(self, pid):
        deadline = time.monotonic() + 2
        while running(pid) and time.monotonic() < deadline:
            time.sleep(.01)
        self.assertFalse(running(pid), 'owned child remains executable after cleanup')

    def test_01_complete_inventory_and_all_failure_classes(self):
        expected = ['test_a_native.py', 'test_b_native.py']
        records = [passing(x) for x in reversed(expected)]
        result = verify.merge_reports(expected, records, final=True)
        self.assertEqual(result['status'], 'PASS'); self.assertEqual(result['tests_run'], 4)
        self.assertEqual([r['module'] for r in result['modules']], expected)
        for rows in [records[:1], records + records[:1], [], [passing('unexpected.py')]]:
            self.assertEqual(verify.merge_reports(expected, rows, final=True)['status'], 'FAIL')
        self.assertEqual(verify.merge_reports([], [], final=True)['status'], 'FAIL')
        for field, value in [('status', 'FAIL'), ('returncode', 1), ('tests_run', 0),
                             ('skipped', [{'test': 'x', 'reason': 'skip'}]), ('expected_failures', 1),
                             ('errors', [{'test': 'x', 'traceback': 'import failed'}]),
                             ('failures', [{'test': 'x', 'traceback': 'assertion failed'}]),
                             ('unexpected_successes', ['unexpected pass'])]:
            rows = copy.deepcopy(records); rows[0][field] = value
            result = verify.merge_reports(expected, rows, final=True)
            self.assertEqual(result['status'], 'FAIL', field)
            self.assertTrue(result['module_inventory_complete'])
        result = verify.merge_reports(expected, records[:1], final=False)
        self.assertEqual(result['status'], 'RUNNING'); self.assertEqual(result['tests_run'], 2)
        self.assertFalse(result['module_inventory_complete'])

    def test_02_skips_and_empty_discovery_cannot_pass(self):
        with tempfile.TemporaryDirectory(prefix='pipecat-verifier-') as td:
            root = Path(td); tests = root / 'tests'; tests.mkdir()
            fixtures = [
                ('test_driver_pass_fixture_native.py', 'def test_actual(self): self.assertEqual(2+2,4)\n', 'PASS'),
                ('test_driver_skip_fixture_native.py', '@unittest.skip("deliberate")\n def test_actual(self): pass\n', 'FAIL'),
                ('test_driver_empty_fixture_native.py', 'pass\n', 'FAIL'),
                ('test_driver_fail_fixture_native.py', 'def test_actual(self): self.fail("deliberate")\n', 'FAIL'),
                ('test_driver_expected_fixture_native.py', '@unittest.expectedFailure\n def test_actual(self): self.fail("expected")\n', 'FAIL'),
                ('test_driver_unexpected_fixture_native.py', '@unittest.expectedFailure\n def test_actual(self): pass\n', 'FAIL'),
            ]
            for name, body, status in fixtures:
                path = tests / name
                path.write_text('import unittest\nclass Fixture(unittest.TestCase):\n ' + body)
                output = root / name[:-3]; output.mkdir()
                with mock.patch.object(verify, 'HIA', root):
                    code = verify.test_one(output, name)
                self.assertEqual(code, 0 if status == 'PASS' else 1)
                self.assertEqual(json.loads((output / 'tests.json').read_text())['status'], status)
            with mock.patch.object(verify, 'HIA', root):
                with self.assertRaises(ValueError): verify.test_one(root, '../test_unlisted_native.py')

    def test_03_stage_exit_code_is_preserved(self):
        with tempfile.TemporaryDirectory(prefix='pipecat-stage-exit-') as td:
            for code in [0, 7]:
                with open(os.devnull, 'wb') as stream:
                    observed, owner = verify.run_stage([sys.executable, '-I', '-c', 'raise SystemExit(' + str(code) + ')'],
                        cwd=td, env=dict(os.environ), stdout=stream, stderr=stream, timeout=5)
                self.assertEqual(observed, code); self.assertFalse(owner['timed_out'])
                self.assertEqual(owner['leader_returncode'], code)
                self.assertTrue(owner['cleanup_complete']); self.assertEqual(owner['remaining_owned_children'], [])
                self.assertEqual(owner['reaped_children'], 1)

    def test_04_timeout_terminates_worker_after_its_leader_exits(self):
        with tempfile.TemporaryDirectory(prefix='pipecat-stage-timeout-') as td:
            marker = Path(td) / 'child.json'
            child = marker_child(marker)
            source = ('import json,os,pathlib,subprocess,sys,time\n'
                      'p=subprocess.Popen([sys.executable,"-I","-c",' + repr(child) + '])\n'
                      'time.sleep(30)\n')
            with open(os.devnull, 'wb') as stream:
                code, owner = verify.run_stage([sys.executable, '-I', '-c', source], cwd=td,
                    env=dict(os.environ), stdout=stream, stderr=stream, timeout=2)
            self.assertEqual(code, 124); self.assertTrue(owner['timed_out']); self.assertTrue(owner['cleanup_complete'])
            record = json.loads(marker.read_text()); self.assertEqual(record['group'], owner['process_group'])
            self.assertGreaterEqual(owner['cleanup_kill_sent'], 1)
            self.assertEqual(owner['reaped_children'], 2)
            self.assert_stopped(record['child'])

    def test_05_early_leader_exit_cleans_orphans_and_cannot_pass(self):
        with tempfile.TemporaryDirectory(prefix='pipecat-stage-early-') as td:
            for leader_code in (0, 7):
                marker = Path(td) / ('child-' + str(leader_code) + '.json')
                source = ('import pathlib,subprocess,sys,time\n'
                          'p=subprocess.Popen([sys.executable,"-I","-c",' + repr(marker_child(marker)) + '])\n'
                          'while not pathlib.Path(' + repr(str(marker)) + ').exists():time.sleep(.01)\n'
                          'raise SystemExit(' + str(leader_code) + ')\n')
                with open(os.devnull, 'wb') as stream:
                    code, owner = verify.run_stage([sys.executable, '-I', '-c', source], cwd=td,
                        env=dict(os.environ), stdout=stream, stderr=stream, timeout=5)
                self.assertEqual(code, 125 if leader_code == 0 else leader_code)
                self.assertEqual(owner['leader_returncode'], leader_code)
                self.assertFalse(owner['timed_out']); self.assertTrue(owner['cleanup_complete'])
                self.assertEqual(owner['unexpected_owned_children'], 1)
                self.assertEqual(owner['reaped_children'], 2)
                self.assert_stopped(json.loads(marker.read_text())['child'])

    def test_06_caller_sigterm_and_parent_death_clean_the_owned_stage(self):
        with tempfile.TemporaryDirectory(prefix='pipecat-stage-cancel-') as td:
            for signum in (signal.SIGTERM, signal.SIGKILL):
                marker = Path(td) / ('child-' + str(signum) + '.json')
                receipt = Path(td) / ('caller-' + str(signum) + '.json')
                source = (import_verifier()
                          + 'import json,pathlib\n'
                          + 'with open(os.devnull,"wb") as f:\n'
                          + ' code,owner=v.run_stage([sys.executable,"-I","-c",'
                          + repr(marker_child(marker)) + '],cwd=' + repr(td)
                          + ',env=dict(os.environ),stdout=f,stderr=f,timeout=20)\n'
                          + 'pathlib.Path(' + repr(str(receipt))
                          + ').write_text(json.dumps({"code":code,"owner":owner}))\n'
                          + 'raise SystemExit(code)\n')
                with open(os.devnull, 'wb') as stream:
                    caller = subprocess.Popen([sys.executable, '-I', '-c', source], stdout=stream, stderr=stream)
                    child_fd = owner_fd = None
                    try:
                        record = self.wait_marker(marker)
                        # Stable handles also keep test-failure cleanup confined
                        # to these observed descendants if a regression occurs.
                        child_fd = os.pidfd_open(record['child'])
                        owner_fd = os.pidfd_open(record['parent'])
                        caller.send_signal(signum)
                        caller.wait(timeout=6)
                        self.assert_stopped(record['child'])
                        self.assert_stopped(record['parent'])
                        if signum == signal.SIGTERM:
                            self.assertEqual(caller.returncode, 128 + signum)
                            result = json.loads(receipt.read_text())
                            self.assertEqual(result['code'], 128 + signum)
                            self.assertTrue(result['owner']['cleanup_complete'])
                            self.assertEqual(result['owner']['cancelled_signal'], signum)
                        else:
                            self.assertEqual(caller.returncode, -signum)
                    finally:
                        for fd in (child_fd, owner_fd):
                            if fd is not None:
                                try: signal.pidfd_send_signal(fd, signal.SIGKILL)
                                except ProcessLookupError: pass
                                os.close(fd)
                        if caller.poll() is None:
                            caller.kill(); caller.wait(timeout=3)

    def test_07_nested_sessions_and_nested_owners_share_the_outer_lifetime(self):
        with tempfile.TemporaryDirectory(prefix='pipecat-stage-nested-') as td:
            # This sibling belongs to the test, never to either stage owner.
            unrelated = subprocess.Popen([sys.executable, '-I', '-c', 'import time;time.sleep(30)'])
            try:
                for nested_owner in (False, True):
                    marker = Path(td) / ('nested-' + str(nested_owner) + '.json')
                    if nested_owner:
                        source = (import_verifier()
                                  + 'with open(os.devnull,"wb") as f:v.run_stage('
                                  + '[sys.executable,"-I","-c",' + repr(marker_child(marker))
                                  + '],cwd=' + repr(td)
                                  + ',env=dict(os.environ),stdout=f,stderr=f,timeout=20)\n')
                    else:
                        source = ('import subprocess,sys,time\n'
                                  'subprocess.Popen([sys.executable,"-I","-c",'
                                  + repr(marker_child(marker)) + '],start_new_session=True)\n'
                                  + 'time.sleep(30)\n')
                    with open(os.devnull, 'wb') as stream:
                        code, owner = verify.run_stage([sys.executable, '-I', '-c', source], cwd=td,
                            env=dict(os.environ), stdout=stream, stderr=stream, timeout=1)
                    record = json.loads(marker.read_text())
                    self.assertNotEqual(record['group'], owner['process_group'])
                    self.assertEqual(code, 124); self.assertTrue(owner['cleanup_complete'])
                    self.assertEqual(owner['remaining_owned_children'], [])
                    self.assert_stopped(record['child'])
                    self.assertIsNone(unrelated.poll(), 'cleanup touched an unrelated sibling')
            finally:
                unrelated.terminate(); unrelated.wait(timeout=3)

    def test_08_recursive_inventory_runs_same_named_files_once_and_retains_failures(self):
        with tempfile.TemporaryDirectory(prefix='pipecat-recursive-tests-') as td:
            root = Path(td); tools = root / 'hia/tools'; tools.mkdir(parents=True)
            driver = tools / 'verify.py'; driver.write_bytes(PATH.read_bytes())
            tests = root / 'hia/tests'; package = tests / 'nested'; package.mkdir(parents=True)
            (package / '__init__.py').write_text('')
            body = 'import unittest\nclass Fixture(unittest.TestCase):\n def test_actual(self):pass\n'
            (tests / 'test_shared_native.py').write_text(body)
            (package / 'test_shared_native.py').write_text(body)
            unique = package / 'test_unique_native.py'; unique.write_text(body)
            expected = ['nested/test_shared_native.py', 'nested/test_unique_native.py', 'test_shared_native.py']
            with mock.patch.object(verify, 'HIA', root / 'hia'):
                self.assertEqual(verify.test_files(), expected)
            for fail in (False, True):
                if fail:
                    unique.write_text(body.replace('pass', 'self.fail("nested failure retained")'))
                    (package / 'test_import_native.py').write_text('import verifier_missing_dependency_for_test\n')
                    (package / 'test_skip_native.py').write_text(body.replace('def test_actual', '@unittest.skip("nested skip")\n def test_actual'))
                    expected = sorted(expected + ['nested/test_import_native.py', 'nested/test_skip_native.py'])
                output = root / ('fail-output' if fail else 'pass-output'); output.mkdir()
                with open(os.devnull, 'wb') as stream:
                    code, owner = verify.run_stage([sys.executable, '-I', '-B', str(driver),
                        '--tests-child', '--output', str(output)], cwd=root, env=dict(os.environ),
                        stdout=stream, stderr=stream, timeout=10)
                result = json.loads((output / 'tests.json').read_text())
                self.assertEqual(code, 1 if fail else 0); self.assertTrue(owner['cleanup_complete'])
                self.assertEqual(result['status'], 'FAIL' if fail else 'PASS')
                self.assertTrue(result['module_inventory_complete'])
                self.assertEqual(result['modules_expected'], expected)
                self.assertEqual(result['workers'], min(4, len(expected)))
                self.assertEqual([row['module'] for row in result['modules']], expected)
                self.assertEqual(result['tests_run'], len(expected))
                self.assertTrue((output / 'test-modules/nested/test_shared_native/tests.json').is_file())
                self.assertTrue((output / 'test-modules/test_shared_native/tests.json').is_file())
                if fail:
                    self.assertEqual(len(result['failures']), 1)
                    self.assertEqual(len(result['errors']), 1)
                    self.assertEqual(len(result['skipped']), 1)

    def test_09_parallel_workers_use_one_global_deadline_and_leave_running_receipt(self):
        with tempfile.TemporaryDirectory(prefix='pipecat-shared-deadline-') as td:
            root = Path(td); tools = root / 'hia/tools'; tools.mkdir(parents=True)
            driver = tools / 'verify.py'; driver.write_bytes(PATH.read_bytes())
            tests = root / 'hia/tests'; tests.mkdir()
            for number in range(4):
                marker = root / ('worker-' + str(number) + '.json')
                body = ('import json,os,pathlib,time,unittest\n'
                        'class Fixture(unittest.TestCase):\n'
                        ' def test_actual(self):\n'
                        '  pathlib.Path(' + repr(str(marker)) + ').write_text(json.dumps({"pid":os.getpid()}))\n'
                        '  time.sleep(5)\n')
                (tests / ('test_slow_' + str(number) + '_native.py')).write_text(body)
            output = root / 'output'; output.mkdir()
            with open(os.devnull, 'wb') as stream:
                code, owner = verify.run_stage([sys.executable, '-I', '-B', str(driver),
                    '--tests-child', '--test-jobs', '2', '--output', str(output)], cwd=root,
                    env=dict(os.environ), stdout=stream, stderr=stream, timeout=2)
            self.assertEqual(code, 124); self.assertTrue(owner['timed_out'])
            self.assertTrue(owner['cleanup_complete']); self.assertEqual(owner['deadline_seconds'], 2)
            result = json.loads((output / 'tests.json').read_text())
            self.assertEqual(result['status'], 'RUNNING')
            self.assertFalse(result['module_inventory_complete'])
            self.assertEqual(len(result['modules_expected']), 4)
            markers = list(root.glob('worker-*.json')); self.assertEqual(len(markers), 2)
            for marker in markers:
                self.assert_stopped(json.loads(marker.read_text())['pid'])
            self.assertEqual(verify.STAGE_TIMEOUTS['execution'], 1200)


if __name__ == '__main__': unittest.main()
