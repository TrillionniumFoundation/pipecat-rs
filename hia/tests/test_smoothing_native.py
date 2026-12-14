"""Execute native binary64 smoothing against original and independent observations."""
import ctypes as C
import hashlib
import json
import math
import os
from pathlib import Path
import random
import struct
import unittest
from native import HIA_ROOT, load_module
from smoothing_cases import bits, cases, canonical

def as_float(value):
    return struct.unpack("<d", struct.pack("<Q", value))[0]

def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

class SmoothingNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("audio/smoothing")
        cls.oracle = None
        path = os.environ.get("PIPECAT_SMOOTHING_ORACLE")
        if path:
            artifact = Path(path)
            receipt = json.loads(artifact.with_suffix(".json").read_text())
            if (receipt.get("schema") != "pipecat.hia.smoothing-oracle.v1"
                    or receipt.get("artifact_sha256") != digest(artifact)
                    or receipt.get("source_sha256") != digest(HIA_ROOT.parent / "rust/crates/pipecat-audio/src/pcm.rs")
                    or receipt.get("bridge_sha256") != digest(Path(__file__).with_name("smoothing_oracle.rs"))
                    or receipt.get("cases_sha256") != digest(Path(__file__).with_name("smoothing_cases.py"))):
                raise AssertionError("oracle receipt does not bind current inputs")
            cls.oracle = C.CDLL(str(artifact))
            cls.oracle.original_exp_smoothing.argtypes = [C.c_uint64] * 3
            cls.oracle.original_exp_smoothing.restype = C.c_uint64
            cls.oracle.original_smoothing_control_bits.restype = C.c_uint32
            if cls.oracle.original_smoothing_control_bits():
                raise AssertionError("oracle hardware floating control mode changed")

    def test_mandatory_original_observation_digest(self):
        fixture = json.loads((Path(__file__).parent / "data/smoothing_original.json").read_text())
        self.assertEqual(fixture["schema"], "pipecat.hia.smoothing-original.v1")
        for key, path in [("source_sha256", HIA_ROOT.parent / "rust/crates/pipecat-audio/src/pcm.rs"),
                          ("bridge_sha256", Path(__file__).with_name("smoothing_oracle.rs")),
                          ("cases_sha256", Path(__file__).with_name("smoothing_cases.py")),
                          ("builder_sha256", Path(__file__).with_name("build_smoothing_oracle.py"))]:
            self.assertEqual(fixture[key], digest(path))
        inputs, outputs, count = hashlib.sha256(), hashlib.sha256(), 0
        for triple in cases():
            result = self.lib.pc_exp_smoothing(*triple)
            outputs.update(struct.pack("<Q", result)); inputs.update(struct.pack("<3Q", *triple))
            if self.oracle:
                self.assertEqual(result, canonical(self.oracle.original_exp_smoothing(*triple)), triple)
            count += 1
        self.assertEqual(count, fixture["observations"])
        self.assertEqual(inputs.hexdigest(), fixture["inputs_sha256"])
        self.assertEqual(outputs.hexdigest(), fixture["canonical_results_sha256"])
        print(json.dumps(dict(smoothing_original_observations=count, live_original=bool(self.oracle))))

    def test_expression_order_and_unclamped_factor(self):
        for value, previous, factor, expected in [(7., 1., 0., 1.), (7., 1., 1., 7.),
                (7., 1., -1., -5.), (7., 1., 2., 13.), (7., 1., 0.5, 4.)]:
            self.assertEqual(self.lib.pc_exp_smoothing(bits(value), bits(previous), bits(factor)), bits(expected))
        maximum = as_float(0x7fefffffffffffff)
        # A zero factor does not skip overflowing/nonfinite subtraction.
        for value, previous, factor in [(float("inf"), 1., 0.), (-maximum, maximum, 0.),
                                       (float("inf"), float("inf"), 1.)]:
            self.assertEqual(self.lib.pc_exp_smoothing(bits(value), bits(previous), bits(factor)), 0x7ff8000000000000)

    def test_repeated_smoothing_matches_independent_hardware_sequence(self):
        rng = random.Random(271828)
        for factor in (-1., -0., 0., 0.001, 0.125, 0.5, 1., 1.25):
            previous, native = 0., bits(0.)
            for _ in range(500):
                value = rng.uniform(-1., 1.)
                previous = previous + factor * (value - previous)
                native = self.lib.pc_exp_smoothing(bits(value), native, bits(factor))
                self.assertEqual(native, canonical(bits(previous)))

    def test_native_receipt_has_only_integer_hia_dependencies(self):
        self.assertEqual([row["module"] for row in self.lib.hia_receipt["inputs"]],
                         ["numeric/float64_ops", "audio/smoothing"])
        claims = self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertIs(claims["direct_machine_code"], True)
        for key in ("c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used", "fallback_used"):
            self.assertIs(claims[key], False)

if __name__ == "__main__":
    unittest.main(verbosity=2)
