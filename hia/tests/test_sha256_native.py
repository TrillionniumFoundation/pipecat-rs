"""SHA-256 and HMAC-SHA256 executed from direct HIA machine-code artifacts."""
from __future__ import annotations
import ctypes as C
import hashlib
import hmac
import json
import random
import unittest
from native import Buffer, load_module

MAX = 1048576
SMALL = 0x80000001

class Sha256NativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("crypto/sha256")
        cls.sha_calls = 0
        cls.hmac_calls = 0

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(sha256_oracle_calls=cls.sha_calls,
                              hmac_sha256_oracle_calls=cls.hmac_calls)))

    def sha(self, raw, expected=None, shift=0):
        source = Buffer(b"\x7b" * shift + raw + b"\x7d" * 3)
        output, scratch = Buffer(43, fill=0xCC), Buffer(109, fill=0xA5)
        before = source.bytes()
        result = self.lib.pc_sha256(C.c_void_p(source.ptr.value + shift), len(raw),
            output.ptr, output.size, scratch.ptr, scratch.size)
        self.assertEqual(result, 0)
        digest = output.bytes()[:32]
        self.assertEqual(digest, hashlib.sha256(raw).digest())
        if expected is not None: self.assertEqual(digest.hex(), expected)
        self.assertEqual(source.bytes(), before)
        self.assertEqual(output.bytes()[32:], b"\xcc" * 11)
        self.assertEqual(scratch.bytes(), b"\0" * 96 + b"\xa5" * 13)
        for buf in (source, output, scratch): buf.assert_canaries()
        type(self).sha_calls += 1
        return digest

    def mac(self, key, raw, expected=None, shift=0):
        k = Buffer(b"\x73" * shift + key + b"\x7d" * 3)
        src = Buffer(b"\x75" * shift + raw + b"\x7d" * 3)
        out, scratch = Buffer(43, fill=0xCC), Buffer(205, fill=0xA5)
        kb, sb = k.bytes(), src.bytes()
        result = self.lib.pc_hmac_sha256(C.c_void_p(k.ptr.value + shift), len(key),
            C.c_void_p(src.ptr.value + shift), len(raw), out.ptr, out.size, scratch.ptr, scratch.size)
        self.assertEqual(result, 0)
        digest = out.bytes()[:32]
        self.assertEqual(digest, hmac.new(key, raw, hashlib.sha256).digest())
        if expected is not None: self.assertEqual(digest.hex()[:len(expected)], expected)
        self.assertEqual((k.bytes(), src.bytes()), (kb, sb))
        self.assertEqual(out.bytes()[32:], b"\xcc" * 11)
        self.assertEqual(scratch.bytes(), b"\0" * 192 + b"\xa5" * 13)
        for buf in (k, src, out, scratch): buf.assert_canaries()
        type(self).hmac_calls += 1
        return digest

    def test_nist_sha256_known_answers(self):
        # NIST NSRL test data publishes the abc, two-block, and million-a vectors.
        # https://www.nist.gov/itl/ai/ai-standards-and-guidelines-group/nsrl-test-data
        vectors = [
            (b"", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
            (b"abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
            (b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
             "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"),
            (b"a" * 1000000, "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"),
        ]
        for raw, expected in vectors: self.sha(raw, expected)

    def test_all_sha_padding_positions_and_multiblock_boundaries(self):
        for base in (0, 64, 128, 1024):
            for remainder in range(64):
                n = base + remainder
                self.sha(bytes((i * 37 + n) & 255 for i in range(n)))
        for n in (255, 256, 257, 511, 512, 513, 4095, 4096, 4097, 8191, 8192, 8193):
            self.sha(bytes((i * 17 + 9) & 255 for i in range(n)))

    def test_sha_all_single_octets_and_seeded_random(self):
        for b in range(256): self.sha(bytes([b]))
        rng = random.Random(2026121401)
        for _ in range(192): self.sha(rng.randbytes(rng.randrange(4097)))

    def test_rfc4231_hmac_known_answers(self):
        # RFC 4231 section 4: https://www.rfc-editor.org/rfc/rfc4231.html
        vectors = [
            (b"\x0b" * 20, b"Hi There",
             "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"),
            (b"Jefe", b"what do ya want for nothing?",
             "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"),
            (b"\xaa" * 20, b"\xdd" * 50,
             "773ea91e36800e46854db8ebd09181a72959098b3ef8c122d9635514ced565fe"),
            (bytes(range(1, 26)), b"\xcd" * 50,
             "82558a389a443c0ea4cc819899f2083a85f0faa3e578f8077a2e3ff46729665b"),
            (b"\x0c" * 20, b"Test With Truncation", "a3b6167473100ee06e0c796c2955552b"),
            (b"\xaa" * 131, b"Test Using Larger Than Block-Size Key - Hash Key First",
             "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"),
            (b"\xaa" * 131,
             b"This is a test using a larger than block-size key and a larger than block-size data. "
             b"The key needs to be hashed before being used by the HMAC algorithm.",
             "9b09ffa71b942fcb27635fbcd5b0e944bfdc63644f0713938a7f51535c3a35e2"),
        ]
        for key, raw, expected in vectors: self.mac(key, raw, expected)

    def test_hmac_key_and_message_boundaries(self):
        keys = (0, 1, 20, 31, 32, 55, 56, 63, 64, 65, 95, 127, 128, 129, 131, 255, 256)
        sizes = (0, 1, 31, 32, 55, 56, 57, 63, 64, 65, 119, 120, 127, 128, 129)
        for kn in keys:
            key = bytes((i * 29 + kn) & 255 for i in range(kn))
            for n in sizes: self.mac(key, bytes((i * 43 + n) & 255 for i in range(n)))

    def test_hmac_seeded_random(self):
        rng = random.Random(2026121402)
        for _ in range(192):
            self.mac(rng.randbytes(rng.randrange(2049)), rng.randbytes(rng.randrange(4097)))

    def test_full_one_mib_message_and_key_limits(self):
        data = bytes(range(256)) * (MAX // 256)
        key = bytes(reversed(range(256))) * (MAX // 256)
        self.sha(data)
        self.mac(key, data)
        self.mac(key, b"")
        self.mac(b"", data)

    def test_short_capacities_are_atomic(self):
        source, key = Buffer(b"abc"), Buffer(b"key")
        for kind, need in (("sha", 96), ("hmac", 192)):
            capacities = [(n, need) for n in range(32)] + [(32, n) for n in range(need)]
            for out_n, scratch_n in capacities:
                out, scratch = Buffer(out_n, fill=0xCC), Buffer(scratch_n, fill=0xA5)
                args = (source.ptr, source.size, out.ptr, out.size, scratch.ptr, scratch.size)
                result = (self.lib.pc_sha256(*args) if kind == "sha" else
                    self.lib.pc_hmac_sha256(key.ptr, key.size, *args))
                self.assertEqual(result, SMALL, (kind, out_n, scratch_n))
                self.assertEqual(out.bytes(), b"\xcc" * out_n)
                self.assertEqual(scratch.bytes(), b"\xa5" * scratch_n)
                out.assert_canaries();scratch.assert_canaries()
        self.assertEqual(source.bytes(), b"abc")
        self.assertEqual(key.bytes(), b"key")

    def test_scratch_sizes_erasure_and_buffer_reuse(self):
        self.assertEqual(self.lib.pc_sha256_scratch_bytes(), 96)
        self.assertEqual(self.lib.pc_hmac_sha256_scratch_bytes(), 192)
        scratch, out = Buffer(205, fill=0xA5), Buffer(43, fill=0xCC)
        for key, raw in ((None, b"first"), (b"key", b"next"), (None, b"final"),
                         (b"x" * 65, b""), (b"", b"no key")):
            src = Buffer(raw)
            before = scratch.bytes()
            if key is None:
                result = self.lib.pc_sha256(src.ptr, src.size, out.ptr, out.size, scratch.ptr, scratch.size)
                expected, need = hashlib.sha256(raw).digest(), 96
            else:
                k = Buffer(key)
                result = self.lib.pc_hmac_sha256(k.ptr, k.size, src.ptr, src.size,
                    out.ptr, out.size, scratch.ptr, scratch.size)
                expected, need = hmac.new(key, raw, hashlib.sha256).digest(), 192
            self.assertEqual(result, 0)
            self.assertEqual(out.bytes(), expected + b"\xcc" * 11)
            self.assertEqual(scratch.bytes(), b"\0" * need + before[need:])
            scratch.assert_canaries();out.assert_canaries()

    def test_unaligned_buffers_and_readonly_key_message_alias(self):
        for shift in range(1, 8):
            raw, key = bytes(range(145)), b"unaligned key" * 9
            self.sha(raw, shift=shift)
            self.mac(key, raw, shift=shift)
            src, out, scratch = Buffer(raw), Buffer(32 + shift + 11, fill=0xCC), Buffer(192 + shift + 13, fill=0xA5)
            self.assertEqual(self.lib.pc_hmac_sha256(src.ptr, src.size, src.ptr, src.size,
                C.c_void_p(out.ptr.value + shift), 43, C.c_void_p(scratch.ptr.value + shift), 205), 0)
            self.assertEqual(out.bytes(), b"\xcc" * shift + hmac.new(raw, raw, hashlib.sha256).digest() + b"\xcc" * 11)
            self.assertEqual(scratch.bytes(), b"\xa5" * shift + b"\0" * 192 + b"\xa5" * 13)
            for b in (src, out, scratch): b.assert_canaries()

    def test_abi_extent_null_overflow_and_mutable_alias_guards(self):
        src, key, out, scratch = Buffer(128, fill=0x11), Buffer(128, fill=0x22), Buffer(43, fill=0xCC), Buffer(205, fill=0xA5)
        baseline = [b.bytes() for b in (src, key, out, scratch)]
        sha = [src.ptr, 3, out.ptr, out.size, scratch.ptr, scratch.size]
        cases = []
        for index in (1, 3, 5):
            args = list(sha);args[index] = MAX + 1;cases.append((args, 1))
        for index in (0, 2, 4):
            args = list(sha);args[index] = None;cases.append((args, 2))
        args = list(sha);args[0], args[1] = C.c_void_p((1 << 64) - 2), 3;cases.append((args, 3))
        args = list(sha);args[2] = src.ptr;cases.append((args, 4))
        args = list(sha);args[4], args[5] = src.ptr, src.size;cases.append((args, 4))
        args = list(sha);args[2] = scratch.ptr;cases.append((args, 4))
        for args, status in cases:
            self.assertEqual(self.lib.pc_sha256(*args), status << 32)
            self.assertEqual([b.bytes() for b in (src, key, out, scratch)], baseline)
        mac = [key.ptr, 3, src.ptr, 3, out.ptr, out.size, scratch.ptr, scratch.size]
        cases = []
        for index in (1, 3, 5, 7):
            args = list(mac);args[index] = MAX + 1;cases.append((args, 1))
        for index in (0, 2, 4, 6):
            args = list(mac);args[index] = None;cases.append((args, 2))
        args = list(mac);args[0],args[1] = C.c_void_p((1 << 64) - 2),3;cases.append((args,3))
        args = list(mac);args[4] = key.ptr;cases.append((args,4))
        args = list(mac);args[6],args[7] = key.ptr,key.size;cases.append((args,4))
        args = list(mac);args[4] = scratch.ptr;cases.append((args,4))
        for args,status in cases:
            self.assertEqual(self.lib.pc_hmac_sha256(*args),status << 32)
            self.assertEqual([b.bytes() for b in (src,key,out,scratch)],baseline)
        for buf in (src,key,out,scratch):buf.assert_canaries()

    def test_null_empty_message_and_key_are_valid(self):
        out, scratch = Buffer(32, fill=0xCC), Buffer(192, fill=0xA5)
        self.assertEqual(self.lib.pc_sha256(None,0,out.ptr,out.size,scratch.ptr,scratch.size),0)
        self.assertEqual(out.bytes(),hashlib.sha256(b"").digest())
        self.assertEqual(self.lib.pc_hmac_sha256(None,0,None,0,out.ptr,out.size,scratch.ptr,scratch.size),0)
        self.assertEqual(out.bytes(),hmac.new(b"",b"",hashlib.sha256).digest())
        self.assertEqual(scratch.bytes(),b"\0"*192)
        out.assert_canaries();scratch.assert_canaries()

if __name__=="__main__":
    unittest.main()
