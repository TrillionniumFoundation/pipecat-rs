"""Execute bounded HIA streaming sinc against mandatory actual-original Rust controls."""
from __future__ import annotations
import ctypes as C
import hashlib
import json
import math
import os
from pathlib import Path
import random
import struct
import subprocess
import sys
import unittest

from native import Buffer, load_module
from build_sinc_oracle import ADAPTER, ROOT, digest, load as load_oracle, source_hashes
from generate_sinc_golden import admissions, bits, cases, float_value, observe_case, round_cases, trig_cases

HERE = Path(__file__).resolve().parent
DATA = HERE / "data/sinc_original_golden.json"
RECEIPT = HERE / "data/sinc_original_golden.receipt.json"
GOLDEN_SHA = "ae9a9d8959e412e0fdc7fdecdc1d96db2ec5357238c71ca7fa11eea2281726b4"
ERROR = 0x80000000
FRAME, CAPACITY, RATE, CHANNELS, RATIO, OVERFLOW, STATE = [ERROR + i for i in range(1, 8)]
MAX_TOTAL = (1 << 58) - 1
FILL = 0xD3


def samples(raw):
    return struct.unpack("<" + "h" * (len(raw) // 2), raw)


def pcm(values):
    return struct.pack("<" + "h" * len(values), *values)


def core(value):
    if value >> 32:
        raise AssertionError("unexpected borrowed ABI rejection: " + hex(value))
    return value


class Resampler:
    def __init__(self, module, config):
        self.module = module
        self.config = config
        extent = module.pc_sinc_state_bytes(*config)
        if extent >= ERROR:
            raise AssertionError(("configuration rejected", config, extent))
        self.extent = extent
        self.state = Buffer(extent + 13, fill=FILL)
        self.work = Buffer(config[2] * 8 + 17, fill=FILL)
        status = module.pc_sinc_init(self.state.ptr, self.state.size, *config)
        if status != 0:
            raise AssertionError(("initialization failed", status))
        self.check_guards()

    def check_guards(self):
        self.state.assert_canaries()
        self.work.assert_canaries()
        assert self.state.bytes()[self.extent:] == bytes([FILL]) * 13
        assert self.work.bytes()[self.config[2] * 8:] == bytes([FILL]) * 17

    def snapshot(self):
        output = Buffer(self.extent + 29, fill=FILL)
        count = core(self.module.pc_sinc_snapshot(self.state.ptr, self.state.size, output.ptr, output.size))
        assert count < ERROR
        assert output.bytes()[count:] == bytes([FILL]) * (output.size - count)
        output.assert_canaries()
        self.check_guards()
        return output.bytes()[:count]

    def operation(self, operation, raw=b""):
        state_before, work_before = self.state.bytes(), self.work.bytes()
        if operation == "reset":
            status = core(self.module.pc_sinc_reset(self.state.ptr, self.state.size))
            self.check_guards()
            return status, b""
        if operation == "process":
            required = core(self.module.pc_sinc_process_required(self.state.ptr, self.state.size, len(raw)))
        else:
            required = core(self.module.pc_sinc_flush_required(self.state.ptr, self.state.size))
        output = Buffer((required if required < ERROR else 0) + 19, fill=FILL)
        if operation == "process":
            source = Buffer(raw)
            status = core(self.module.pc_sinc_process(
                self.state.ptr, self.state.size, source.ptr, source.size,
                output.ptr, output.size, self.work.ptr, self.work.size))
            assert source.bytes() == raw
            source.assert_canaries()
        else:
            status = core(self.module.pc_sinc_flush(self.state.ptr, self.state.size,
                                                   output.ptr, output.size, self.work.ptr, self.work.size))
        assert status == required, (operation, self.config, status, required)
        used = status if status < ERROR else 0
        assert output.bytes()[used:] == bytes([FILL]) * (output.size - used)
        output.assert_canaries()
        if status >= ERROR:
            assert self.state.bytes() == state_before
            assert self.work.bytes() == work_before
        self.check_guards()
        return status, output.bytes()[:used]


class SincNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = load_module("audio/sinc")
        cls.math = load_module("audio/sinc_math")
        cls.controls = json.loads(DATA.read_text())
        cls.receipt = json.loads(RECEIPT.read_text())
        cls.oracle = load_oracle(os.environ["PIPECAT_SINC_ORACLE"]) if os.environ.get("PIPECAT_SINC_ORACLE") else None
        cls.maximum_pcm_error = 0
        cls.differing_pcm_samples = 0
        cls.compared_pcm_samples = 0
        cls.outputs = {}

    def assert_pcm_close(self, actual, expected, context=""):
        self.assertEqual(len(actual), len(expected), context)
        first, second = samples(actual), samples(expected)
        differences = [abs(a - b) for a, b in zip(first, second)]
        maximum = max(differences, default=0)
        type(self).maximum_pcm_error = max(type(self).maximum_pcm_error, maximum)
        type(self).differing_pcm_samples += sum(value != 0 for value in differences)
        type(self).compared_pcm_samples += len(differences)
        self.assertLessEqual(maximum, 1, context)

    def test_01_mandatory_original_evidence(self):
        self.assertEqual(digest(DATA), GOLDEN_SHA)
        self.assertEqual(self.receipt["golden_sha256"], GOLDEN_SHA)
        self.assertEqual(self.receipt["schema"], "pipecat.hia.sinc-original-golden-receipt.v1")
        self.assertEqual(self.controls["schema"], "pipecat.hia.sinc-original-golden.v1")
        self.assertEqual(self.receipt["original_sources"], source_hashes())
        self.assertEqual(self.receipt["oracle"]["original_sources"], source_hashes())
        self.assertEqual(self.receipt["adapter_sha256"], digest(ADAPTER))
        self.assertEqual(self.receipt["builder_sha256"], digest(HERE / "build_sinc_oracle.py"))
        self.assertEqual(self.receipt["recorder_sha256"], digest(HERE / "generate_sinc_golden.py"))
        self.assertEqual(self.receipt["oracle"]["adapter_sha256"], digest(ADAPTER))
        self.assertEqual(self.receipt["oracle"]["builder_sha256"], digest(HERE / "build_sinc_oracle.py"))
        self.assertFalse(self.receipt["oracle"]["production_dependency"])
        self.assertEqual(self.receipt["oracle"]["rust_release"], "1.98.0")
        definitions = cases()
        self.assertEqual(len(definitions), self.receipt["case_count"])
        self.assertEqual(len(self.controls["cases"]), 124)
        self.assertEqual(sum(len(case["steps"]) for case in self.controls["cases"]), 609)
        for expected, recorded in zip(definitions, self.controls["cases"]):
            plain = {key: recorded[key] for key in ("label", "config", "metadata")}
            plain["steps"] = [{key: value for key, value in step.items() if key in ("op", "input")}
                              for step in recorded["steps"]]
            self.assertEqual(plain, expected)
        self.assertEqual([row[:3] for row in self.controls["admissions"]], [list(x) for x in admissions()])
        self.assertEqual([int(row[0], 16) for row in self.controls["trig"]], trig_cases())

    def test_02_constructor_order_rates_and_channel_profile(self):
        for input_rate, output_rate, channels, original in self.controls["admissions"]:
            # The bounded adapter rejects otherwise valid channel counts above 64
            # at the original first PcmFormat validation stage.
            expected = RATE if input_rate == 0 else CHANNELS if channels == 0 or channels > 64 else original
            with self.subTest(config=(input_rate, output_rate, channels)):
                self.assertEqual(self.native.pc_sinc_configuration(input_rate, output_rate, channels), expected)
                result = self.native.pc_sinc_state_bytes(input_rate, output_rate, channels)
                if expected:
                    self.assertEqual(result, expected)
                    buffer = Buffer(2048, fill=FILL)
                    before = buffer.bytes()
                    self.assertEqual(self.native.pc_sinc_init(buffer.ptr, buffer.size, input_rate, output_rate, channels), expected)
                    self.assertEqual(buffer.bytes(), before)
                    buffer.assert_canaries()
                else:
                    self.assertLess(result, 1 << 20)
                    state = Resampler(self.native, (input_rate, output_rate, channels))
                    header = struct.unpack("<14Q", state.snapshot()[:112])
                    ratio = output_rate / input_rate
                    cutoff = min(ratio, 1.0) * 0.94
                    radius = math.ceil(32.0 / cutoff)
                    self.assertEqual(header[:6], (input_rate, output_rate, channels, bits(cutoff), radius,
                                                  0 if input_rate == output_rate else radius))
                if self.oracle:
                    self.assertEqual(self.oracle.oracle_sinc_admission(input_rate, output_rate, channels), original)

    def test_03_actual_original_streams_and_snapshots(self):
        for case in self.controls["cases"]:
            with self.subTest(case=case["label"]):
                if self.oracle:
                    definition = {key: case[key] for key in ("label", "config", "metadata")}
                    definition["steps"] = [{key: value for key, value in step.items() if key in ("op", "input")}
                                           for step in case["steps"]]
                    self.assertEqual(observe_case(self.oracle, definition), case)
                state = Resampler(self.native, case["config"])
                self.assertEqual(state.snapshot().hex(), case["initial"])
                collected = bytearray()
                for index, step in enumerate(case["steps"]):
                    status, output = state.operation(step["op"], bytes.fromhex(step.get("input", "")))
                    self.assertEqual(status, step["status"], (case["label"], index))
                    self.assert_pcm_close(output, bytes.fromhex(step["output"]), (case["label"], index))
                    self.assertEqual(state.snapshot().hex(), step["snapshot"], (case["label"], index, "snapshot"))
                    collected.extend(output)
                self.outputs[case["label"]] = bytes(collected)

    def test_04_native_sin_cos_against_actual_rust(self):
        maximum = 0.0
        for raw, sine, cosine in self.controls["trig"]:
            raw, sine, cosine = int(raw, 16), int(sine, 16), int(cosine, 16)
            for name, expected in (("sin", sine), ("cos", cosine)):
                actual = getattr(self.math, "pc_sinc_" + name)(raw)
                error = abs(float_value(actual) - float_value(expected))
                maximum = max(maximum, error)
                self.assertLessEqual(error, 2.25e-16, (name, hex(raw), hex(actual), hex(expected)))
                if self.oracle:
                    self.assertEqual(getattr(self.oracle, "oracle_sinc_" + name)(raw), expected)
        self.assertEqual(self.math.pc_sinc_sin(0), 0)
        self.assertEqual(self.math.pc_sinc_sin(1 << 63), 1 << 63)
        self.assertEqual(self.math.pc_sinc_cos(1 << 63), bits(1.0))
        for value in [bits(math.nextafter(105.0, math.inf)), bits(-106.0),
                      bits(math.inf), bits(-math.inf), 0x7ff0000000000001, 0xfff8000000000000]:
            self.assertEqual(self.math.pc_sinc_sin(value), 0x7ff8000000000000)
            self.assertEqual(self.math.pc_sinc_cos(value), 0x7ff8000000000000)
        self.assertEqual(self.math.pc_sinc_trig(bits(1.0), 2), 0x7ff8000000000000)
        type(self).maximum_trig_error = maximum

    def test_05_all_pcm_half_boundaries_against_actual_rust_digest(self):
        inputs, outputs = hashlib.sha256(), hashlib.sha256()
        count = 0
        for raw in round_cases():
            actual = self.math.pc_sinc_pcm_round(raw)
            inputs.update(struct.pack("<Q", raw))
            outputs.update(struct.pack("<h", actual))
            if self.oracle:
                self.assertEqual(actual, self.oracle.oracle_sinc_round(raw), hex(raw))
            count += 1
        expected = self.controls["round"]
        self.assertEqual(count, expected["count"])
        self.assertEqual(count, 196614)
        self.assertEqual(inputs.hexdigest(), expected["input_sha256"])
        self.assertEqual(outputs.hexdigest(), expected["output_sha256"])

    def test_06_native_chunk_invariance_at_arbitrary_byte_boundaries(self):
        for case in self.controls["cases"]:
            if case["metadata"].get("family") != "chunk":
                continue
            raw = b"".join(bytes.fromhex(step.get("input", "")) for step in case["steps"])
            expected = b"".join(bytes.fromhex(step["output"]) for step in case["steps"])
            baseline = None
            for size in [1, 3, 127, 320, 1023, 4096]:
                state = Resampler(self.native, case["config"])
                output = b"".join(state.operation("process", raw[at:at + size])[1] for at in range(0, len(raw), size))
                output += state.operation("flush")[1]
                if baseline is None:
                    baseline = output
                self.assertEqual(output, baseline, (case["label"], size))
                self.assert_pcm_close(output, expected, (case["label"], size))

    def test_07_dc_short_lengths_spectral_rejection_and_passband(self):
        for case in self.controls["cases"]:
            family = case["metadata"].get("family")
            if family not in ("dc", "short", "alias", "passband"):
                continue
            if case["label"] not in self.outputs:
                state = Resampler(self.native, case["config"])
                output = b"".join(state.operation(step["op"], bytes.fromhex(step.get("input", "")))[1]
                                  for step in case["steps"])
            else:
                output = self.outputs[case["label"]]
            input_rate, output_rate, channels = case["config"]
            frames = case["metadata"]["frames"]
            self.assertEqual(len(output), ((frames * output_rate + input_rate // 2) // input_rate) * channels * 2)
            values = samples(output)
            if family == "dc":
                self.assertTrue(all(value == case["metadata"]["sample"] for value in values))
            if family == "alias":
                margin = output_rate // 50
                middle = values[margin:-margin]
                rms = math.sqrt(sum(x * x for x in middle) / len(middle))
                self.assertLess(rms, 2.0)
            if family == "passband":
                margin = output_rate // 50
                errors = [values[index] - 10000 * math.sin(2 * math.pi * 1000 * index / output_rate)
                          for index in range(margin, len(values) - margin)]
                rms = math.sqrt(sum(x * x for x in errors) / len(errors))
                self.assertLess(rms, 1.0, (case["label"], rms))

    def test_08_state_output_work_capacity_failures_are_atomic(self):
        state = Resampler(self.native, (8000, 16000, 2))
        raw = pcm([1000, -1000] * 100)
        source = Buffer(raw)
        required = core(self.native.pc_sinc_process_required(state.state.ptr, state.state.size, len(raw)))
        self.assertGreater(required, 0)
        for out_size, work_size in [(required - 1, 16), (required, 15)]:
            output, work = Buffer(out_size, fill=FILL), Buffer(work_size, fill=FILL)
            before = (state.state.bytes(), output.bytes(), work.bytes())
            result = self.native.pc_sinc_process(state.state.ptr, state.state.size, source.ptr, source.size,
                                                  output.ptr, output.size, work.ptr, work.size)
            self.assertEqual(result, CAPACITY)
            self.assertEqual((state.state.bytes(), output.bytes(), work.bytes()), before)
            output.assert_canaries(); work.assert_canaries(); source.assert_canaries()
        state.operation("process", raw)
        required = core(self.native.pc_sinc_flush_required(state.state.ptr, state.state.size))
        for out_size, work_size in [(required - 1, 16), (required, 15)]:
            output, work = Buffer(out_size, fill=FILL), Buffer(work_size, fill=FILL)
            before = (state.state.bytes(), output.bytes(), work.bytes())
            result = self.native.pc_sinc_flush(state.state.ptr, state.state.size,
                                               output.ptr, output.size, work.ptr, work.size)
            self.assertEqual(result, CAPACITY)
            self.assertEqual((state.state.bytes(), output.bytes(), work.bytes()), before)
        self.assertEqual(state.operation("flush")[0], required)
        state.operation("process", b"\x42")
        before = state.state.bytes()
        self.assertEqual(self.native.pc_sinc_flush(state.state.ptr, state.state.size, None, 0, None, 0), FRAME)
        self.assertEqual(state.state.bytes(), before)
        short = Buffer(state.extent - 1, fill=FILL)
        before = short.bytes()
        self.assertEqual(self.native.pc_sinc_init(short.ptr, short.size, 8000, 16000, 2), CAPACITY)
        self.assertEqual(short.bytes(), before)
        snapshot = state.snapshot()
        output = Buffer(len(snapshot) - 1, fill=FILL)
        before = output.bytes()
        self.assertEqual(self.native.pc_sinc_snapshot(state.state.ptr, state.state.size, output.ptr, output.size), CAPACITY)
        self.assertEqual(output.bytes(), before)

    def test_09_corrupt_state_rejected_before_any_mutation(self):
        initial = Resampler(self.native, (8000, 16000, 2))
        corruptions = {0: 0, 8: 0, 16: 4294967296, 24: 65, 32: bits(math.nan),
                       40: 0, 48: 1, 56: 1, 64: 1, 72: MAX_TOTAL + 1,
                       80: 1, 88: 1, 96: 1, 104: 1, 112: 4, 120: 0, 128: 1, 136: 1}
        states = []
        for at, value in corruptions.items():
            raw = bytearray(initial.state.bytes())
            struct.pack_into("<Q", raw, at, value)
            states.append(bytes(raw))
        states += [b"", initial.state.bytes()[:143], initial.state.bytes()[:initial.extent - 1]]
        for index, raw in enumerate(states):
            state, output, work, source = Buffer(raw), Buffer(4096, fill=FILL), Buffer(16, fill=FILL), Buffer(b"\x00\x00")
            before = (state.bytes(), output.bytes(), work.bytes())
            with self.subTest(corruption=index):
                self.assertEqual(self.native.pc_sinc_reset(state.ptr, state.size), STATE)
                self.assertEqual(self.native.pc_sinc_process_required(state.ptr, state.size, 2), STATE)
                self.assertEqual(self.native.pc_sinc_flush_required(state.ptr, state.size), STATE)
                self.assertEqual(self.native.pc_sinc_snapshot(state.ptr, state.size, output.ptr, output.size), STATE)
                self.assertEqual(self.native.pc_sinc_process(state.ptr, state.size, source.ptr, source.size,
                                                             output.ptr, output.size, work.ptr, work.size), STATE)
                self.assertEqual(self.native.pc_sinc_flush(state.ptr, state.size, output.ptr, output.size,
                                                           work.ptr, work.size), STATE)
                self.assertEqual((state.bytes(), output.bytes(), work.bytes()), before)
                state.assert_canaries(); output.assert_canaries(); work.assert_canaries()

    def test_10_borrowed_abi_errors_and_zero_extent(self):
        state = Resampler(self.native, (8000, 16000, 1))
        source, output, work = Buffer(b"\x00\x00"), Buffer(4096, fill=FILL), Buffer(8, fill=FILL)
        base = [state.state.ptr, state.state.size, source.ptr, source.size,
                output.ptr, output.size, work.ptr, work.size]
        trials = []
        for position in [0, 2, 4, 6]:
            args = list(base); args[position + 1] = 1048577; trials.append((1, args))
            args = list(base); args[position] = None; args[position + 1] = 1; trials.append((2, args))
            args = list(base); args[position] = C.c_void_p((1 << 64) - 16); args[position + 1] = 32; trials.append((3, args))
        for left, right in [(0, 2), (0, 4), (0, 6), (2, 4), (2, 6), (4, 6)]:
            args = list(base); args[right] = args[left]; args[right + 1] = 1; trials.append((4, args))
        before = (state.state.bytes(), source.bytes(), output.bytes(), work.bytes())
        for expected, args in trials:
            self.assertEqual(self.native.pc_sinc_process(*args), expected << 32)
            self.assertEqual((state.state.bytes(), source.bytes(), output.bytes(), work.bytes()), before)
        self.assertEqual(self.native.pc_sinc_process(state.state.ptr, state.state.size, None, 0, None, 0, None, 0), 0)
        self.assertEqual(self.native.pc_sinc_flush(state.state.ptr, state.state.size, None, 0, None, 0), 0)
        self.assertEqual(self.native.pc_sinc_process_required(state.state.ptr, state.state.size, 1048577), OVERFLOW)
        for buf in (state.state, source, output, work): buf.assert_canaries()

    def test_11_large_exact_counters_and_explicit_frame_limit(self):
        for input_rate, output_rate in [(1, 64), (64, 1), (4294967295, 4294967294)]:
            state = Resampler(self.native, (input_rate, output_rate, 1))
            raw = bytearray(state.state.bytes())
            radius, capacity = struct.unpack_from("<QQ", raw, 40)
            total = MAX_TOTAL
            next_output = ((total - radius) * output_rate + input_rate - 1) // input_rate
            center, remainder = divmod(next_output * input_rate, output_rate)
            base = min(max(center - radius, 0), total - 1)
            for at, value in [(56, base % capacity), (64, base), (72, total), (80, next_output),
                              (88, center), (96, remainder), (104, 1)]:
                struct.pack_into("<Q", raw, at, value)
            state.state = Buffer(raw)
            snapshot = struct.unpack("<14Q", state.snapshot()[:112])
            self.assertEqual(snapshot[8:13], (base, total, next_output, center, bits(remainder / output_rate)))
            self.assertEqual(self.native.pc_sinc_process_required(state.state.ptr, state.state.size, 0), 0)
            self.assertEqual(self.native.pc_sinc_process_required(state.state.ptr, state.state.size, 2), OVERFLOW)
            before = state.state.bytes()
            status, output = state.operation("process", b"\x00\x00")
            self.assertEqual(status, OVERFLOW)
            self.assertEqual(output, b"")
            self.assertEqual(state.state.bytes(), before)
            target = (total * output_rate + input_rate // 2) // input_rate
            required = (target - next_output) * 2
            self.assertEqual(self.native.pc_sinc_flush_required(state.state.ptr, state.state.size), required)
            status, output = state.operation("flush")
            self.assertEqual(status, required)
            self.assertEqual(output, bytes(required))
            self.assertEqual(struct.unpack("<14Q", state.snapshot()[:112])[6:], (0,) * 8)

    def test_12_channel_isolation_identity_and_history_bound(self):
        raw = pcm([value for i in range(97) for value in (((i * 1801) % 65536) - 32768, 0)])
        stereo = Resampler(self.native, (44100, 48000, 2))
        mono = Resampler(self.native, (44100, 48000, 1))
        stereo_output = stereo.operation("process", raw)[1] + stereo.operation("flush")[1]
        left = pcm(list(samples(raw))[::2])
        mono_output = mono.operation("process", left)[1] + mono.operation("flush")[1]
        split = samples(stereo_output)
        self.assertEqual(pcm(split[::2]), mono_output)
        self.assertTrue(all(value == 0 for value in split[1::2]))
        state = Resampler(self.native, (48000, 8000, 2))
        for index in range(20):
            state.operation("process", pcm([index * 317, -index * 317] * 97))
            header = struct.unpack("<14Q", state.snapshot()[:112])
            self.assertLessEqual(header[6], 2 * header[5] + 1)
        identity = Resampler(self.native, (12345, 12345, 64))
        incoming = bytes(range(256)) * 7
        emitted = identity.operation("process", incoming[:127])[1]
        emitted += identity.operation("process", incoming[127:])[1]
        self.assertEqual(emitted, incoming)
        header = struct.unpack("<14Q", identity.snapshot()[:112])
        self.assertEqual(header[5:], (0,) * 9)
        self.assertEqual(identity.operation("flush")[1], b"")

    def test_13_unaligned_buffers_and_exact_extent_limits(self):
        config = (8000, 16000, 2)
        extent = self.native.pc_sinc_state_bytes(*config)
        storage = C.create_string_buffer(bytes([FILL]) * (extent + 2))
        pointer = C.c_void_p(C.addressof(storage) + 1)
        self.assertEqual(self.native.pc_sinc_init(pointer, extent, *config), 0)
        raw = pcm([12, -34] * 51)
        input_storage = C.create_string_buffer(bytes([FILL]) + raw + bytes([FILL]))
        input_pointer = C.c_void_p(C.addressof(input_storage) + 1)
        required = self.native.pc_sinc_process_required(pointer, extent, len(raw))
        output_storage = C.create_string_buffer(bytes([FILL]) * (required + 2))
        output_pointer = C.c_void_p(C.addressof(output_storage) + 1)
        scratch_storage = C.create_string_buffer(bytes([FILL]) * 18)
        scratch_pointer = C.c_void_p(C.addressof(scratch_storage) + 1)
        self.assertEqual(self.native.pc_sinc_process(pointer, extent, input_pointer, len(raw),
                                                      output_pointer, required, scratch_pointer, 16), required)
        for storage, used in [(storage, extent), (input_storage, len(raw)),
                               (output_storage, required), (scratch_storage, 16)]:
            self.assertEqual(storage.raw[0], FILL)
            self.assertEqual(storage.raw[used + 1], FILL)
        # An accepted input range can require more than one permitted output range.
        up = Resampler(self.native, (1, 64, 1))
        required = self.native.pc_sinc_process_required(up.state.ptr, up.state.size, 1048576)
        self.assertGreater(required, 1048576)
        self.assertLess(required, ERROR)
        source, output = Buffer(1048576), Buffer(1048576, fill=FILL)
        before = (up.state.bytes(), output.bytes(), up.work.bytes())
        self.assertEqual(self.native.pc_sinc_process(up.state.ptr, up.state.size, source.ptr, source.size,
                                                      output.ptr, output.size, up.work.ptr, up.work.size), CAPACITY)
        self.assertEqual((up.state.bytes(), output.bytes(), up.work.bytes()), before)

    def test_14_reproducible_native_source_and_direct_dependencies(self):
        subprocess.run([sys.executable, "-I", "-B", str(ROOT / "hia/audio/generate_sinc.py"), "--check"],
                       check=True, capture_output=True, timeout=30)
        for module in [self.native, self.math]:
            claims = module.hia_receipt["artifacts"]["shared"]["claims"]
            self.assertTrue(claims["direct_machine_code"])
            for key in ["fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used"]:
                self.assertFalse(claims[key])

    @classmethod
    def tearDownClass(cls):
        print("Sinc qualification: %d compared PCM samples; maximum error %d LSB; %d differing samples; max trig abs error %.3g" %
              (cls.compared_pcm_samples, cls.maximum_pcm_error, cls.differing_pcm_samples,
               getattr(cls, "maximum_trig_error", 0.0)))


if __name__ == "__main__":
    unittest.main()

