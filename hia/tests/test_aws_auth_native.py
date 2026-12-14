"""Direct HIA auth primitives with retained and live original chrono observations."""
from __future__ import annotations
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import unittest
from urllib.parse import quote_from_bytes
from native import Buffer, HIA_ROOT, load_module

INVALID, SMALL, LARGE = 0x80000001, 0x80000002, 0x80000003
EXTENT, MASK = 1 << 20, (1 << 64) - 1
CHRONO_PROFILES = ("four_digit_years", "gregorian_cycle", "clock_boundaries", "byte_mutations")
FIXTURE = Path(__file__).with_name("data") / "aws_auth_original.json"

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def chrono_cases(profile):
    if profile == "four_digit_years":
        for year in range(10000):
            for month, day in ((2, 28), (2, 29), (2, 30), (1, 0), (12, 32), (1, 1)):
                yield f"{year:04}{month:02}{day:02}T000000Z".encode()
    elif profile == "gregorian_cycle":
        for year in range(400):
            for month in range(14):
                for day in range(33):
                    yield f"{year:04}{month:02}{day:02}T120060Z".encode()
    elif profile == "clock_boundaries":
        for hour in range(25):
            for minute in range(61):
                for second in range(62):
                    yield f"20240229T{hour:02}{minute:02}{second:02}Z".encode()
    elif profile == "byte_mutations":
        base = b"20240229T235960Z"
        for i in range(16):
            for byte in range(256): yield base[:i] + bytes([byte]) + base[i + 1:]
        for i in range(16): yield base[:i]
        yield base + b"x"; yield base + b"\0"
    else:
        raise ValueError(profile)

def observe_chrono(function, profile, paired=None):
    inputs, results = hashlib.sha256(), hashlib.sha256()
    count = accepted = 0
    for raw in chrono_cases(profile):
        status = function(raw, len(raw))
        if status not in (0, INVALID):
            raise AssertionError(("unexpected chrono status", raw, status))
        if paired is not None:
            expected = paired(raw, len(raw))
            if status != expected: raise AssertionError(("original chrono mismatch", raw, status, expected))
        inputs.update(struct.pack("<I", len(raw))); inputs.update(raw)
        results.update(struct.pack("<I", status))
        count += 1; accepted += status == 0
    return dict(count=count, accepted=accepted, input_sha256=inputs.hexdigest(),
                result_sha256=results.hexdigest())

def encoded(raw, double=False):
    result = quote_from_bytes(raw, safe="")
    return result.replace("%3D", "%253D").encode() if double else result.encode()

def descriptors(pairs):
    rows, strings = [], bytearray()
    for key, value in pairs:
        if isinstance(key, str): key = key.encode()
        if isinstance(value, str): value = value.encode()
        at = len(strings); strings += key
        value_at = len(strings); strings += value
        rows.append(struct.pack("<4Q", at, len(key), value_at, len(value)))
    return b"".join(rows), bytes(strings)

class AwsAuthNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("protocol/aws_auth")
        cls.oracle, cls.paired_calls = None, 0
        cls.fixture = json.loads(FIXTURE.read_text())
        original = HIA_ROOT.parent / "rust/crates/pipecat-aws-common/src/auth.rs"
        lock = HIA_ROOT.parent / "rust/Cargo.lock"
        bridge = Path(__file__).with_name("aws_auth_oracle.rs")
        if (cls.fixture.get("schema") != "pipecat.hia.aws-auth-original.v1"
                or cls.fixture["source_sha256"] != digest(original)
                or cls.fixture["source_lock_sha256"] != digest(lock)
                or cls.fixture["bridge_sha256"] != digest(bridge)
                or set(cls.fixture["profiles"]) != set(CHRONO_PROFILES)):
            raise AssertionError("retained chrono evidence does not bind current original source")
        path = os.environ.get("PIPECAT_AWS_AUTH_ORACLE")
        if path:
            artifact = Path(path)
            receipt = json.loads(artifact.with_name("aws-auth-oracle.build.json").read_text())
            if (receipt.get("schema") != "pipecat.hia.aws-auth-oracle-build.v1"
                    or receipt.get("test_only") is not True
                    or receipt["source_sha256"] != digest(original)
                    or receipt["source_lock_sha256"] != digest(lock)
                    or receipt["bridge_sha256"] != digest(bridge)
                    or receipt["artifact_sha256"] != digest(artifact)):
                raise AssertionError("live original oracle receipt mismatch")
            cls.oracle = C.CDLL(str(artifact))
            signatures = {
                "region": [C.c_void_p, C.c_uint64], "date": [C.c_void_p, C.c_uint64],
                "names": [C.c_void_p, C.c_uint64] * 2,
                "credentials": [C.c_void_p, C.c_uint64] * 3 + [C.c_uint32],
                "domain": [C.c_void_p, C.c_uint64] * 2,
                "encode": [C.c_void_p, C.c_uint64, C.c_uint32, C.c_void_p, C.c_uint64],
                "query": [C.c_void_p, C.c_uint64] * 3}
            for suffix, args in signatures.items():
                fn = getattr(cls.oracle, "aws_auth_oracle_" + suffix)
                fn.argtypes, fn.restype = args, C.c_uint32

    @classmethod
    def tearDownClass(cls):
        print(json.dumps({"aws_auth_live_original": cls.oracle is not None,
                          "paired_original_calls": cls.paired_calls,
                          "retained_chrono_cases": sum(v["count"] for v in cls.fixture["profiles"].values())},
                         sort_keys=True))

    def scalar(self, native, original, raw, expected):
        src = Buffer(raw)
        status = getattr(self.lib, native)(src.ptr, src.size)
        self.assertEqual(status, expected, (native, raw)); src.assert_canaries()
        if self.oracle is not None:
            self.assertEqual(getattr(self.oracle, original)(src.ptr, src.size), status, (original, raw))
            type(self).paired_calls += 1

    def output(self, native, original, raw, expected=None, capacity=None, double=None):
        src = Buffer(raw)
        if capacity is None: capacity = min(EXTENT, max(32, len(raw) * 5 + 8))
        out = Buffer(capacity, fill=0xCC)
        args = [src.ptr, src.size] + ([] if double is None else [double])
        status = getattr(self.lib, native)(*args, out.ptr, out.size)
        if status >= INVALID:
            self.assertEqual(out.bytes(), b"\xCC" * capacity); value = None
        else:
            value = out.bytes()[:status]
            self.assertEqual(out.bytes()[status:], b"\xCC" * (capacity - status))
        if expected is not None: self.assertEqual(status, expected)
        src.assert_canaries(); out.assert_canaries(); self.assertEqual(src.bytes(), raw)
        if self.oracle is not None and original:
            other = Buffer(capacity, fill=0xCC)
            result = getattr(self.oracle, original)(*args, other.ptr, other.size)
            self.assertEqual((result, other.bytes()), (status, out.bytes()), original)
            other.assert_canaries(); type(self).paired_calls += 1
        return status, value

    def credentials(self, access, secret, token, present, expected):
        buffers = [Buffer(value) for value in (access, secret, token)]
        args = [v for b in buffers for v in (b.ptr, b.size)] + [present]
        result = self.lib.pc_aws_credentials_validate(*args)
        self.assertEqual(result, expected)
        if self.oracle is not None:
            self.assertEqual(self.oracle.aws_auth_oracle_credentials(*args), result)
            type(self).paired_calls += 1
        for b in buffers: b.assert_canaries()

    def query(self, pairs, expected=None, capacity=None, raw_inputs=None):
        records, raw = descriptors(pairs) if raw_inputs is None else raw_inputs
        desc, strings = Buffer(records), Buffer(raw)
        if capacity is None: capacity = min(EXTENT, len(raw) * 5 + len(pairs) * 2 + 16)
        out = Buffer(capacity, fill=0xCC)
        args = [desc.ptr, desc.size, strings.ptr, strings.size]
        size = self.lib.pc_aws_query_encoded_size(*args)
        result = self.lib.pc_aws_query_encode(*args, out.ptr, out.size)
        if result >= INVALID:
            self.assertEqual(out.bytes(), b"\xCC" * capacity)
            if result != SMALL: self.assertEqual(size, result)
            value = None
        else:
            self.assertEqual(result, size); value = out.bytes()[:result]
            self.assertEqual(out.bytes()[result:], b"\xCC" * (capacity - result))
        if expected is not None: self.assertEqual(result, expected)
        if self.oracle is not None:
            other = Buffer(capacity, fill=0xCC)
            status = self.oracle.aws_auth_oracle_query(*args, other.ptr, other.size)
            self.assertEqual((status, other.bytes()), (result, out.bytes()))
            type(self).paired_calls += 1; other.assert_canaries()
        for b in (desc, strings, out): b.assert_canaries()
        self.assertEqual((desc.bytes(), strings.bytes()), (records, raw))
        return result, value

    def test_01_native_receipt_and_original_chrono_profiles(self):
        claims = self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for key in ("fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used"):
            self.assertFalse(claims[key])
        paired = None if self.oracle is None else self.oracle.aws_auth_oracle_date
        for profile in CHRONO_PROFILES:
            observed = observe_chrono(self.lib.pc_aws_timestamp_validate, profile, paired)
            self.assertEqual(observed, self.fixture["profiles"][profile], profile)
            if paired is not None: type(self).paired_calls += observed["count"]

    def test_02_timestamp_date_prefix_and_chrono_specific_cases(self):
        good = [b"00000101T000000Z", b"00000229T235960Z", b"20240229T000060Z",
                b"20240229T123460Z", b"99991231T235960Z", b"20000229T120000Z"]
        bad = [b"19000229T000000Z", b"20240230T000000Z", b"20240229T240000Z",
               b"20240229T006000Z", b"20240229T000061Z", b"20240101t000000Z",
               b"20240101T000000z", b"", b"20240101T000000Zjunk", "秘密20241010T01".encode()]
        for raw in good + bad:
            self.scalar("pc_aws_timestamp_validate", "aws_auth_oracle_date", raw, 0 if raw in good else INVALID)
            status, value = self.output("pc_aws_timestamp_date", None, raw, 8 if raw in good else INVALID)
            if raw in good: self.assertEqual(value, raw[:8])
        self.output("pc_aws_timestamp_date", None, good[0], SMALL, capacity=7)
        self.output("pc_aws_timestamp_date", None, bad[0], INVALID, capacity=0)

    def test_03_credential_ascii_classes_and_lengths(self):
        self.credentials(b"AKIDEXAMPLE", b"S/+=!~", b"", 0, 0)
        self.credentials(b"AKIDEXAMPLE", b"S/+=!~", b"TOKEN/+=", 1, 0)
        for byte in range(256):
            raw = bytes([byte])
            alnum = 48 <= byte <= 57 or 65 <= byte <= 90 or 97 <= byte <= 122
            graphic = 33 <= byte <= 126
            self.credentials(raw, b"secret", b"", 0, 0 if alnum else INVALID)
            self.credentials(b"A", raw, b"", 0, 0 if graphic else INVALID)
            self.credentials(b"A", b"secret", raw, 1, 0 if graphic else INVALID)
        for width, target in [(256, "access"), (4096, "secret"), (16384, "token")]:
            for size in (0, 1, width - 1, width, width + 1):
                values = dict(access=b"A", secret=b"S", token=b"T")
                values[target] = b"A" * size
                self.credentials(values["access"], values["secret"], values["token"], 1,
                                 0 if 1 <= size <= width else INVALID)
        self.credentials(b"A", b"S", b"", 1, INVALID)
        self.credentials(b"A", b"S", b"unexpected", 0, INVALID)
        self.credentials(b"A", b"S", b"", 2, INVALID)

    def test_04_region_and_service_are_distinct(self):
        for raw in (b"us-east-1", b"cn-north-1", b"a", b"1", b"a--z", b"a" * 63):
            self.scalar("pc_aws_region_validate", "aws_auth_oracle_region", raw, 0)
        for raw in (b"", b"-", b"-a", b"a-", b"A", b"us_east_1", b"a" * 64, "中国".encode()):
            self.scalar("pc_aws_region_validate", "aws_auth_oracle_region", raw, INVALID)
        valid_region = Buffer(b"us-east-1")
        for byte in range(256):
            raw = bytes([byte])
            ordinary = 97 <= byte <= 122 or 48 <= byte <= 57
            self.scalar("pc_aws_region_validate", "aws_auth_oracle_region", b"a" + raw + b"z",
                        0 if ordinary or byte == 45 else INVALID)
            self.scalar("pc_aws_region_validate", "aws_auth_oracle_region", raw,
                        0 if ordinary else INVALID)
            service = Buffer(raw)
            expected = 0 if ordinary or byte == 45 else INVALID
            self.assertEqual(self.lib.pc_aws_service_validate(service.ptr, service.size), expected)
            args = [valid_region.ptr, valid_region.size, service.ptr, service.size]
            self.assertEqual(self.lib.pc_aws_signing_names_validate(*args), expected)
            if self.oracle is not None:
                self.assertEqual(self.oracle.aws_auth_oracle_names(*args), expected)
                type(self).paired_calls += 1
        for service in (b"-", b"-a-", b"---", b"polly", b"bedrock", b"s" * 63, b"", b"s" * 64):
            src = Buffer(service); expected = 0 if service and len(service) <= 63 else INVALID
            self.assertEqual(self.lib.pc_aws_service_validate(src.ptr, src.size), expected)
        bad_region, good_service = Buffer(b"-"), Buffer(b"polly")
        self.assertEqual(self.lib.pc_aws_signing_names_validate(
            bad_region.ptr, bad_region.size, good_service.ptr, good_service.size), INVALID)

    def test_05_domain_is_the_original_prefix_rule(self):
        for raw in (b"", b"cn", b"cn-", b"cn-north-1", b"CN-north-1", b"us-east-1",
                    "cn-秘密".encode(), b"cn-\0", b"not-a-region", b"cn-" + b"x" * (EXTENT - 3)):
            expected = b"amazonaws.com.cn" if raw.startswith(b"cn-") else b"amazonaws.com"
            self.assertEqual(self.output("pc_aws_domain", "aws_auth_oracle_domain", raw)[1], expected)
        self.output("pc_aws_domain", "aws_auth_oracle_domain", b"cn-", SMALL, capacity=15)
        self.output("pc_aws_domain", "aws_auth_oracle_domain", b"", SMALL, capacity=12)
        self.output("pc_aws_domain", "aws_auth_oracle_domain", b"\xFF", INVALID)

    def test_06_component_encoding_ascii_and_utf8(self):
        rng = random.Random(631902)
        values = [b"", b"AZaz09-_.~", b"/ path?x=a=b", b"+/==%", bytes(range(128)),
                  "你好🙂é\u0000".encode(), "\U0010FFFF".encode()]
        values += [bytes([byte]) for byte in range(128)]
        for _ in range(240):
            points = [rng.randrange(0x110000) for _ in range(rng.randrange(40))]
            values.append("".join(chr(p) for p in points if not 0xD800 <= p <= 0xDFFF).encode())
        for raw in values:
            for double in (0, 1):
                expected = encoded(raw, double)
                result, actual = self.output("pc_aws_component_encode", "aws_auth_oracle_encode",
                                             raw, len(expected), double=double)
                self.assertEqual(actual, expected)
                src = Buffer(raw)
                self.assertEqual(self.lib.pc_aws_component_encoded_size(src.ptr, src.size, double), len(expected))
                if expected:
                    self.output("pc_aws_component_encode", "aws_auth_oracle_encode", raw,
                                SMALL, capacity=len(expected) - 1, double=double)
        for raw in [bytes([byte]) for byte in range(128, 256)] + [b"\xC0\xAF", b"\xED\xA0\x80", b"\xF4\x90\x80\x80"]:
            self.output("pc_aws_component_encode", "aws_auth_oracle_encode", raw, INVALID, double=0)
        self.output("pc_aws_component_encode", "aws_auth_oracle_encode", b"x", INVALID, double=2)

    def test_07_query_sorting_double_equals_and_empty_fields(self):
        pairs = [(b"z", b"=="), (b"a/", b"/ "), ("é", "你好"), (b"", b""), (b"A", b"%3D")]
        raw_pairs = [(k.encode() if isinstance(k, str) else k,
                      v.encode() if isinstance(v, str) else v) for k, v in pairs]
        expected = b"&".join(encoded(k) + b"=" + encoded(v, True) for k, v in sorted(raw_pairs))
        self.assertEqual(self.query(pairs)[1], expected)
        self.assertEqual(self.query([]), (0, b""))
        self.assertEqual(self.query([(b"", b"")]), (1, b"="))
        self.assertEqual(self.query([(b"", b"=")])[1], b"=%253D")
        self.query(pairs, SMALL, capacity=len(expected) - 1)
        self.assertEqual(self.query(pairs, capacity=len(expected)), (len(expected), expected))

    def test_08_query_generated_maps_and_original_formatter(self):
        rng = random.Random(610498)
        for case in range(220):
            pairs = []
            for i in range(rng.randrange(25)):
                name = (rng.choice(["", "é", "/", "=", "你", " "]) + f"{case}-{i}").encode()
                value = rng.choice(["", "x=+y", "/", "🙂", "\0", "\r\n", "你好"]) * rng.randrange(20)
                pairs.append((name, value.encode()))
            rng.shuffle(pairs)
            expected = b"&".join(encoded(k) + b"=" + encoded(v, True) for k, v in sorted(pairs))
            self.assertEqual(self.query(pairs), (len(expected), expected))
        pairs = [(f"{n:03}".encode(), b"=") for n in range(128)]
        expected = b"&".join(k + b"=%253D" for k, _ in pairs)
        self.assertEqual(self.query(list(reversed(pairs)))[1], expected)
        self.query(pairs + [(b"extra", b"x")], LARGE)

    def test_09_query_invalid_descriptors_utf8_duplicates_are_atomic(self):
        for pairs in [[(b"a", b"1"), (b"a", b"2")], [(b"", b"a"), (b"", b"b")],
                      [(b"\xFF", b"x")], [(b"x", b"\xFF")]]:
            self.query(pairs, INVALID)
        for data in (b"x", b"x" * 31, b"x" * 33):
            self.query([], INVALID, raw_inputs=(data, b""))
        for values in [(MASK, 1, 0, 0), (0, MASK, 0, 0), (0, 0, MASK, 1),
                       (0, 0, 0, MASK), (2, 0, 0, 0)]:
            self.query([], INVALID, raw_inputs=(struct.pack("<4Q", *values), b"x"))
        # Selected read-only ranges may overlap; unselected bytes are not strings.
        self.assertEqual(self.query([], raw_inputs=(struct.pack("<4Q", 0, 1, 0, 1), b"=\xFF"))[1],
                         b"%3D=%253D")

    def test_10_exact_extent_and_required_size_queries(self):
        raw = b"a" * EXTENT
        self.assertEqual(self.output("pc_aws_component_encode", "aws_auth_oracle_encode", raw,
                                     EXTENT, capacity=EXTENT, double=0)[1], raw)
        for double, width in [(0, 3), (1, 5)]:
            raw = b"=" * EXTENT; src = Buffer(raw)
            self.assertEqual(self.lib.pc_aws_component_encoded_size(src.ptr, src.size, double), width * EXTENT)
            self.output("pc_aws_component_encode", "aws_auth_oracle_encode", raw,
                        SMALL, capacity=EXTENT, double=double)
        value = b"x" * (EXTENT - 1)
        self.assertEqual(self.query([(b"", value)], capacity=EXTENT), (EXTENT, b"=" + value))
        self.query([(b"=", b"=" * (EXTENT - 1))], SMALL, capacity=EXTENT)
        self.output("pc_aws_component_encode", "aws_auth_oracle_encode", b"", 0, capacity=0, double=1)

    def test_11_borrowed_abi_guards_and_unaligned_ranges(self):
        src, out = Buffer(b"20240229T000060Z"), Buffer(32, fill=0xCC)
        self.assertEqual(self.lib.pc_aws_timestamp_validate(None, 1), 2 << 32)
        self.assertEqual(self.lib.pc_aws_timestamp_validate(None, EXTENT + 1), 1 << 32)
        self.assertEqual(self.lib.pc_aws_timestamp_validate(C.c_void_p(MASK - 3), 16), 3 << 32)
        self.assertEqual(self.lib.pc_aws_timestamp_date(src.ptr, src.size, src.ptr, src.size), 4 << 32)
        self.assertEqual(self.lib.pc_aws_component_encode(src.ptr, src.size, 0, src.ptr, src.size), 4 << 32)
        self.assertEqual(out.bytes(), b"\xCC" * 32)
        padded = Buffer(b"!" + src.bytes() + b"?")
        result = self.lib.pc_aws_timestamp_date(C.c_void_p(padded.ptr.value + 1), 16,
                                               C.c_void_p(out.ptr.value + 1), 8)
        self.assertEqual(result, 8)
        self.assertEqual(out.bytes(), b"\xCC20240229" + b"\xCC" * 23)
        for b in (src, out, padded): b.assert_canaries()
        self.assertEqual(self.lib.pc_aws_component_encode(None, 0, 0, None, 0), 0)

if __name__ == "__main__":
    unittest.main(verbosity=2)
