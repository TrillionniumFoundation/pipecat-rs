"""Native telephony lifecycle, with optional unchanged Rust wire/session oracle."""
import argparse
import ctypes as C
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import unittest
from native import Buffer, load_module

ERROR = 0x80000000
MAX64 = (1 << 64) - 1
ROOT = Path(__file__).resolve().parents[2]


@dataclass
class ReferenceSession:
    provider: int
    policy: int
    state: int = 0
    last: int | None = None

    def step(self, event, sequence):
        if not 0 <= event <= 9 or sequence == 0:
            return ERROR + 2
        if self.state == 3:
            return ERROR + 4
        if self.policy and self.last is not None and sequence is not None and sequence <= self.last:
            return ERROR + 5
        transitions = {0: {0: 1}, 1: {0: 2, 1: 2}, 2: {2: 2},
                       3: {2: 2}, 4: {2: 2}, 5: {2: 3}}
        errors = {0: 6, 1: 7, 2: 8, 3: 8, 4: 8, 5: 9}
        if self.provider == 3:
            transitions[2][1] = 2
        if event in transitions:
            if self.state not in transitions[event]:
                return ERROR + errors[event]
            self.state = transitions[event][self.state]
        if sequence is not None:
            self.last = sequence
        return self.state

    def fields(self):
        return self.provider, self.policy, self.state, int(self.last is not None), self.last or 0


def packet(provider, event, sequence, as_string=False):
    """Provider wire fixtures; expected event tags remain independent of the parser."""
    if provider == 3 and event == 2:
        return b'\0\0\x01\0', 1, 2, None
    names = ['connected', 'start', 'media', 'dtmf', 'mark', 'stop',
             'clearedAudio', 'websocket:notify', 'error', 'unrecognized']
    kind = event
    if provider == 3:
        names[0], names[3], names[6] = 'websocket:connected', 'websocket:dtmf', 'websocket:cleared'
        if event in (1, 4, 5, 8):
            kind = 9
    elif provider == 1:
        names[4] = 'playedStream'
        if event == 7:
            kind = 9
    else:
        if event in (6, 7) or (provider == 4 and event == 4):
            kind = 9
    value = {'event': names[event],
             ['streamSid', 'streamId', 'stream_id', 'stream_id', 'stream_sid'][provider]: 'stream'}
    if event == 1:
        value['start'] = {}
    if event == 2:
        value['media'] = {'payload': 'AAA='}
    if event == 3:
        if provider == 3:
            value['digit'] = 1
        else:
            value['dtmf'] = {'digit': '1'}
    if event == 4:
        if provider == 1:
            value['name'] = 'checkpoint'
        else:
            value['mark'] = {'name': 'checkpoint'}
    if sequence is not None:
        value['sequence_number' if provider == 2 else 'sequenceNumber'] = (
            '000' + str(sequence) if as_string else sequence)
    return json.dumps(value, separators=(',', ':')).encode(), 0, kind, sequence


class TelephonySessionNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('protocol/telephony_session')
        cls.original, cls.original_steps, cls.native_steps = None, 0, 0
        if os.environ.get('PIPECAT_TELEPHONY_ORACLE'):
            path = Path(os.environ['PIPECAT_TELEPHONY_ORACLE']).resolve()
            receipt = json.loads((path.parents[2] / 'oracle-build.json').read_text())
            if hashlib.sha256(path.read_bytes()).hexdigest() != receipt['library_sha256']:
                raise RuntimeError('Original oracle artifact hash mismatch')
            sources = {'telephony': 'rust/crates/pipecat-protocol/src/telephony.rs',
                       'rtvi': 'rust/crates/pipecat-protocol/src/rtvi.rs',
                       'protocol': 'rust/crates/pipecat-protocol/src/lib.rs',
                       'g711': 'rust/crates/pipecat-audio/src/g711.rs',
                       'pcm': 'rust/crates/pipecat-audio/src/pcm.rs',
                       'lock': 'rust/Cargo.lock', 'bridge': 'hia/tests/telephony_session_oracle.rs'}
            for name, source in sources.items():
                if hashlib.sha256((ROOT / source).read_bytes()).hexdigest() != receipt['inputs'][name]:
                    raise RuntimeError('Original oracle source mismatch: ' + name)
            cls.original = C.CDLL(str(path))
            for name, params, result in [
                ('new', [C.c_uint32, C.c_uint32], C.c_void_p),
                ('free', [C.c_void_p], None),
                ('parse', [C.c_void_p, C.c_void_p, C.c_uint64, C.c_uint32, C.c_void_p], C.c_uint64),
                ('accept', [C.c_void_p, C.c_void_p, C.c_uint64, C.c_uint32], C.c_uint64),
                ('snapshot', [C.c_void_p, C.c_void_p], None),
            ]:
                fn = getattr(cls.original, 'pc_tel_original_' + name)
                fn.argtypes, fn.restype = params, result

    def new(self, provider, policy):
        state = Buffer(56, fill=0xCC)
        self.assertEqual(self.lib.pc_telephony_session_init(state.ptr, state.size, provider, policy), 0)
        model = ReferenceSession(provider, int(provider <= 1) if policy == 2 else policy)
        self.check_state(state, model)
        return state, model

    def check_state(self, state, model):
        expected = struct.pack('<5Q', *model.fields())
        self.assertEqual(state.bytes(), b'HITEL001' + expected + b'\xcc' * 8)
        out = Buffer(48, fill=0xCC)
        self.assertEqual(self.lib.pc_telephony_session_snapshot(state.ptr, state.size, out.ptr, out.size), 0)
        self.assertEqual(out.bytes(), expected + b'\xcc' * 8)
        state.assert_canaries(); out.assert_canaries()

    def step(self, state, model, event, sequence):
        before = state.bytes()
        expected = model.step(event, sequence)
        result = self.lib.pc_telephony_session_step(state.ptr, state.size, event,
                                                   int(sequence is not None), sequence or 0)
        self.assertEqual(result, expected, (model.provider, model.policy, event, sequence))
        if result & ERROR:
            self.assertEqual(state.bytes(), before)
        self.check_state(state, model)
        type(self).native_steps += 1
        return result

    def test_initialization_defaults_capacity_and_alignment(self):
        for provider in range(5):
            for policy in range(3):
                self.new(provider, policy)
        for size in range(48):
            state = Buffer(size, fill=0xCC)
            self.assertEqual(self.lib.pc_telephony_session_init(state.ptr, size, 0, 2), ERROR + 3)
            self.assertEqual(state.bytes(), b'\xcc' * size); state.assert_canaries()
        for provider, policy in ((5, 0), (MAX64 & 0xffffffff, 0), (0, 3), (0, 0xffffffff)):
            state = Buffer(56, fill=0xCC)
            self.assertEqual(self.lib.pc_telephony_session_init(state.ptr, state.size, provider, policy), ERROR + 2)
            self.assertEqual(state.bytes(), b'\xcc' * 56)
            self.assertEqual(self.lib.pc_telephony_session_init(state.ptr, 0, provider, policy), ERROR + 2)
        state = Buffer(50, fill=0xCC)
        ptr = C.c_void_p(state.ptr.value + 1)
        self.assertEqual(self.lib.pc_telephony_session_init(ptr, 48, 4, 2), 0)
        self.assertEqual(state.bytes(), b'\xccHITEL001' + struct.pack('<5Q', 4, 0, 0, 0, 0) + b'\xcc')
        self.assertEqual(self.lib.pc_telephony_session_step(ptr, 48, 1, 1, MAX64), 2)
        state.assert_canaries()

    def test_all_states_events_and_sequence_precedence(self):
        for provider in range(5):
            for policy in range(2):
                for initial in range(4):
                    for event in range(10):
                        for sequence in (None, 0, 7, 8, 9, MAX64):
                            state, model = self.new(provider, policy)
                            self.step(state, model, 9, 8)
                            if initial == 1:
                                self.step(state, model, 0, None)
                            elif initial >= 2:
                                self.step(state, model, 1, None)
                                if initial == 3:
                                    self.step(state, model, 5, None)
                            self.step(state, model, event, sequence)

    def test_sequence_memory_and_terminal_boundaries(self):
        for provider in range(5):
            for policy in range(3):
                state, model = self.new(provider, policy)
                for event, sequence in [(9, 20), (0, None), (1, 21), (2, 10),
                                        (6, None), (7, MAX64), (8, MAX64),
                                        (9, 1), (5, None), (9, MAX64)]:
                    self.step(state, model, event, sequence)
        state, model = self.new(3, 2)
        self.step(state, model, 0, 1)
        self.assertEqual(self.step(state, model, 2, None), 2)
        self.assertEqual(model.last, 1)

    def test_deterministic_event_sequences(self):
        rng = random.Random(557903)
        for _ in range(500):
            state, model = self.new(rng.randrange(5), rng.randrange(3))
            for _ in range(20):
                self.step(state, model, rng.randrange(10), rng.choice((None, 0, 1, 9, MAX64, rng.randrange(1, 50))))

    def test_provider_wire_traces_against_original_when_configured(self):
        rng = random.Random(735802)
        for provider in range(5):
            for policy in range(3):
                for trial in range(10):
                    state, model = self.new(provider, policy)
                    host = self.original.pc_tel_original_new(provider, policy) if self.original else None
                    if self.original:
                        self.assertTrue(host)
                    try:
                        for step in range(25):
                            event = [0, 1, 2, 3, 4, 6, 7, 8, 9, 5][step] if step < 10 else rng.randrange(10)
                            sequence = rng.choice((None, 1, 9, 10, MAX64, step + 1))
                            wire, binary, kind, sequence = packet(provider, event, sequence, bool(trial % 2))
                            source, parsed = Buffer(wire), Buffer(24, fill=0xCC)
                            if host:
                                result = self.original.pc_tel_original_parse(host, source.ptr, source.size, binary, parsed.ptr)
                                self.assertEqual(result, 0, (provider, event, wire))
                                self.assertEqual(struct.unpack('<3Q', parsed.bytes()),
                                                 (kind, int(sequence is not None), sequence or 0), wire)
                            expected = self.step(state, model, kind, sequence)
                            if host:
                                actual = self.original.pc_tel_original_accept(host, source.ptr, source.size, binary)
                                self.assertEqual(actual, expected, (provider, event, wire))
                                out = Buffer(48, fill=0xCC)
                                self.original.pc_tel_original_snapshot(host, out.ptr)
                                self.assertEqual(out.bytes(), struct.pack('<5Q', *model.fields()) + b'\xcc' * 8)
                                out.assert_canaries(); type(self).original_steps += 1
                            self.assertEqual(source.bytes(), wire)
                            source.assert_canaries(); parsed.assert_canaries()
                    finally:
                        if host:
                            self.original.pc_tel_original_free(host)

    def test_invalid_states_and_arguments_are_atomic(self):
        valid, model = self.new(0, 2)
        invalid = [valid.bytes()[:size] for size in range(48)]
        for offset, value in ((0, 0), (8, 5), (16, 2), (24, 4), (32, 2), (40, 1)):
            raw = bytearray(valid.bytes()); struct.pack_into('<Q', raw, offset, value); invalid.append(bytes(raw))
        raw = bytearray(valid.bytes()); struct.pack_into('<Q', raw, 32, 1); invalid.append(bytes(raw))
        for raw in invalid:
            state, out = Buffer(raw), Buffer(40, fill=0xCC)
            self.assertEqual(self.lib.pc_telephony_session_step(state.ptr, state.size, 99, 2, 0), ERROR + 1)
            self.assertEqual(self.lib.pc_telephony_session_snapshot(state.ptr, state.size, out.ptr, out.size), ERROR + 1)
            self.assertEqual(state.bytes(), raw); self.assertEqual(out.bytes(), b'\xcc' * 40)
            state.assert_canaries(); out.assert_canaries()
        for event, present, sequence in ((10, 0, 0), (0xffffffff, 0, 0), (9, 2, 1), (9, 1, 0)):
            before = valid.bytes()
            self.assertEqual(self.lib.pc_telephony_session_step(valid.ptr, valid.size, event, present, sequence), ERROR + 2)
            self.assertEqual(valid.bytes(), before)
        self.assertEqual(self.lib.pc_telephony_session_step(valid.ptr, valid.size, 9, 0, MAX64), 0)
        self.check_state(valid, model)

    def test_snapshot_capacity_and_unaligned_output(self):
        state, model = self.new(2, 0)
        self.step(state, model, 1, MAX64)
        for capacity in range(40):
            out = Buffer(capacity, fill=0xCC)
            self.assertEqual(self.lib.pc_telephony_session_snapshot(state.ptr, state.size, out.ptr, out.size), ERROR + 3)
            self.assertEqual(out.bytes(), b'\xcc' * capacity); out.assert_canaries()
        out = Buffer(43, fill=0xCC)
        self.assertEqual(self.lib.pc_telephony_session_snapshot(state.ptr, state.size, C.c_void_p(out.ptr.value + 1), 41), 0)
        self.assertEqual(out.bytes(), b'\xcc' + struct.pack('<5Q', *model.fields()) + b'\xcc\xcc')
        self.check_state(state, model); out.assert_canaries()

    def test_borrowed_guards(self):
        state, model = self.new(0, 1)
        before = state.bytes(); out = Buffer(48, fill=0xCC)
        step, snap, init = (self.lib.pc_telephony_session_step,
                            self.lib.pc_telephony_session_snapshot, self.lib.pc_telephony_session_init)
        self.assertEqual(step(None, 48, 0, 0, 0) >> 32, 2)
        self.assertEqual(step(state.ptr, (1 << 20) + 1, 0, 0, 0) >> 32, 1)
        self.assertEqual(step(C.c_void_p(MAX64 - 3), 48, 0, 0, 0) >> 32, 3)
        self.assertEqual(snap(state.ptr, state.size, state.ptr, state.size) >> 32, 4)
        self.assertEqual(snap(state.ptr, state.size, C.c_void_p(state.ptr.value + 1), 40) >> 32, 4)
        self.assertEqual(snap(state.ptr, state.size, None, 40) >> 32, 2)
        self.assertEqual(init(None, 48, 0, 2) >> 32, 2)
        self.assertEqual(state.bytes(), before); self.assertEqual(out.bytes(), b'\xcc' * 48)
        state.assert_canaries(); out.assert_canaries()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--build-original-oracle', type=Path)
    parser.add_argument('--oracle-library', type=Path)
    parser.add_argument('--cargo', default='cargo')
    parser.add_argument('--rustc')
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()
    if args.build_original_oracle:
        from build_telephony_oracle import build
        args.oracle_library = build(args.build_original_oracle, args.cargo, args.rustc)
    if args.oracle_library:
        os.environ['PIPECAT_TELEPHONY_ORACLE'] = str(args.oracle_library.resolve())
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(TelephonySessionNativeTests))
    if args.report:
        cls = TelephonySessionNativeTests
        receipt = getattr(getattr(cls, 'lib', None), 'hia_receipt', {})
        report = dict(schema='pipecat.hia.telephony-session-test.v1',
            status='PASS' if result.wasSuccessful() and not result.skipped else 'FAIL',
            tests_run=result.testsRun, errors=len(result.errors), failures=len(result.failures), skipped=len(result.skipped),
            native_steps=cls.native_steps, original_session_accept_calls=cls.original_steps,
            original_oracle_used=cls.original is not None, native_source_sha256=receipt.get('source_sha256'),
            full_native_wire_codec=False, hosted_test_driver=True)
        args.report.write_text(json.dumps(report, indent=2) + '\n')
    return 0 if result.wasSuccessful() and not result.skipped else 1


if __name__ == '__main__':
    raise SystemExit(main())
