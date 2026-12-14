"""Original fixtures and independent controls for native text markup operations."""
import argparse
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import re
import struct
import sys
import unittest
from native import Buffer, load_module

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / 'rust/crates/pipecat-text/tests/fixtures/source_traces.json'
INVALID, SMALL = 0x80000001, 0x80000002
FUNCTIONS = ['strip_markup', 'strip_complete_markup', 'raw_offset_after_clean_chars',
             'split_markup_runs', 'scalar_count', 'char_to_byte']


def strip_fragment(text):
    return re.sub(r'<[^>]*(?:>|$)', '', text)


def raw_offset(text, amount):
    if not amount:
        return 0
    clean = 0
    for index in range(len(text)):
        # Prefix fragments are swallowed, matching the source streaming rule.
        clean = len(strip_fragment(text[:index + 1]))
        if clean >= amount:
            return index + 1
    return len(text)


def split_runs(text):
    tags = list(re.finditer(r'<[^>]+>', text))
    if not tags:
        return [text] if text else []
    parts, previous = [], None
    for token in re.finditer(r'\s+|\S+', text):
        tagged = any(tag.start() < token.end() and token.start() < tag.end() for tag in tags)
        if tagged == previous:
            parts[-1] += token.group()
        else:
            parts.append(token.group())
            previous = tagged
    return parts


class TextMarkupNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('text/markup')
        cls.oracle = None
        cls.original_calls = 0
        cls.fixture_calls = 0
        if os.environ.get('PIPECAT_MARKUP_ORACLE'):
            cls.oracle = C.CDLL(os.environ['PIPECAT_MARKUP_ORACLE'])
            cls.oracle.pc_markup_oracle.argtypes = [C.c_uint32, C.c_void_p, C.c_uint64,
                                                    C.c_uint64, C.c_void_p, C.c_uint64]
            cls.oracle.pc_markup_oracle.restype = C.c_uint64

    def call(self, name, raw, amount=0, capacity=None):
        raw = raw.encode() if isinstance(raw, str) else raw
        op = FUNCTIONS.index(name)
        capacity = capacity if capacity is not None else (0 if op in (2, 4, 5) else min(1 << 20, max(32, len(raw) * 16)))
        source, out = Buffer(raw), Buffer(capacity, fill=0xCC)
        fn = getattr(self.lib, 'pc_text_' + name)
        if op in (2, 5):
            result = fn(source.ptr, source.size, amount)
        elif op == 4:
            result = fn(source.ptr, source.size)
        else:
            result = fn(source.ptr, source.size, out.ptr, out.size)
        self.assertEqual(result >> 32, 0)
        self.assertEqual(source.bytes(), raw)
        source.assert_canaries(); out.assert_canaries()
        if self.oracle is not None:
            expected_out = Buffer(capacity, fill=0xCC)
            expected = self.oracle.pc_markup_oracle(op, source.ptr, source.size, amount,
                                                    expected_out.ptr, expected_out.size)
            self.assertEqual(result, expected, (name, raw[:120], amount))
            self.assertEqual(out.bytes(), expected_out.bytes(), (name, raw[:120]))
            expected_out.assert_canaries()
            type(self).original_calls += 1
        if result & 0x80000000:
            self.assertEqual(out.bytes(), b'\xcc' * capacity)
            return result
        used = result * 16 if op == 3 else result if op in (0, 1) else 0
        self.assertEqual(out.bytes()[used:], b'\xcc' * (capacity - used))
        if op in (0, 1):
            return out.bytes()[:result].decode()
        if op == 3:
            parts, previous = [], 0
            for start, size in struct.iter_unpack('<QQ', out.bytes()[:used]):
                self.assertEqual(start, previous)
                self.assertGreater(size, 0)
                self.assertLessEqual(start + size, len(raw))
                parts.append(raw[start:start + size].decode())
                previous = start + size
            self.assertEqual(previous, len(raw))
            return parts
        return result

    def test_all_original_markup_source_fixtures(self):
        rows = json.loads(FIXTURE.read_text())['utility_calls']
        selected = [row for row in rows if row['function'] in FUNCTIONS]
        self.assertEqual(len(selected), 73)
        for row in selected:
            amount = max(0, row['args'][1]) if len(row['args']) > 1 else 0
            self.assertEqual(self.call(row['function'], row['args'][0], amount), row['result'], row['test'])
        type(self).fixture_calls += len(selected)

    def test_empty_nested_incomplete_and_adjacent_markup(self):
        values = ['', '<>', '<<>', '<><a>', '>plain<tail', '<tail<more', 'a<x> b </x>c',
                  'x<a b="c > d">e', '<a>\n</a>', '<\n>', '🙂 <voice name="你 好">世界</voice>!']
        for text in values:
            self.assertEqual(self.call('strip_markup', text), strip_fragment(text))
            self.assertEqual(self.call('strip_complete_markup', text), re.sub(r'<[^>]+>', '', text))
            self.assertEqual(self.call('split_markup_runs', text), split_runs(text))
            for n in (0, 1, 2, len(text), len(text) + 20, (1 << 64) - 1):
                self.assertEqual(self.call('raw_offset_after_clean_chars', text, n), raw_offset(text, n))

    def test_random_documents_against_independent_regex_model(self):
        rng = random.Random(441059)
        alphabet = list('abc<> /="\n\t\r') + ['你', '好', '🙂', '\u0345', '\u00a0', '\u2003', '\x1c']
        for _ in range(2500):
            text = ''.join(rng.choice(alphabet) for _ in range(rng.randrange(100)))
            self.assertEqual(self.call('strip_markup', text), strip_fragment(text))
            self.assertEqual(self.call('strip_complete_markup', text), re.sub(r'<[^>]+>', '', text))
            self.assertEqual(self.call('split_markup_runs', text), split_runs(text))
            n = rng.randrange(len(text) + 5)
            self.assertEqual(self.call('raw_offset_after_clean_chars', text, n), raw_offset(text, n))
            self.assertEqual(self.call('char_to_byte', text, n), len(text[:n].encode()))

    def test_utf8_scalar_traversal_over_every_unicode_scalar(self):
        # Traverse all 1,112,064 scalar values in bounded valid buffers.
        for start in range(0, 0x110000, 10000):
            text = ''.join(chr(cp) for cp in range(start, min(start + 10000, 0x110000))
                           if not 0xD800 <= cp <= 0xDFFF and cp not in (60, 62))
            self.assertEqual(self.call('scalar_count', text), len(text))
            for n in (0, 1, len(text) // 2, len(text), (1 << 64) - 1):
                self.assertEqual(self.call('char_to_byte', text, n), len(text[:n].encode()))
                self.assertEqual(self.call('raw_offset_after_clean_chars', text, n), min(n, len(text)))
        self.assertEqual(self.call('scalar_count', '<>'), 2)

    def test_whitespace_token_boundaries(self):
        separators = '\t\n\v\f\r\x1c\x1d\x1e\x1f \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000'
        for char in separators + '\u200b\ufeff':
            text = 'a' + char + '<b' + char + 'c>' + char + 'd'
            self.assertEqual(self.call('split_markup_runs', text), split_runs(text))
            self.assertEqual(bool(self.lib.pc_text_markup_whitespace(ord(char))), char.isspace())

    def test_invalid_utf8_capacity_and_canaries(self):
        for raw in [b'\xff', b'\xc0\x80', b'\xed\xa0\x80', b'\xf4\x90\x80\x80', b'x<a>\xe2\x82']:
            for name in FUNCTIONS:
                self.assertEqual(self.call(name, raw), INVALID)
        text = '前<a>中</a>后 <b c> 尾'
        for name in FUNCTIONS[:2]:
            expected = self.call(name, text)
            size = len(expected.encode())
            self.assertEqual(self.call(name, text, capacity=size), expected)
            self.assertEqual(self.call(name, text, capacity=size - 1), SMALL)
        runs = self.call('split_markup_runs', text)
        self.assertEqual(self.call('split_markup_runs', text, capacity=len(runs) * 16), runs)
        self.assertEqual(self.call('split_markup_runs', text, capacity=len(runs) * 16 - 1), SMALL)
        self.assertEqual(self.call('strip_markup', '<all>', capacity=0), '')
        self.assertEqual(self.call('split_markup_runs', '', capacity=0), [])

    def test_foreign_buffer_guards(self):
        source, output = Buffer(b'abc'), Buffer(32)
        fn = self.lib.pc_text_strip_markup
        self.assertEqual(fn(source.ptr, (1 << 20) + 1, output.ptr, output.size) >> 32, 1)
        self.assertEqual(fn(None, 3, output.ptr, output.size) >> 32, 2)
        self.assertEqual(fn(C.c_void_p((1 << 64) - 2), 3, output.ptr, output.size) >> 32, 3)
        self.assertEqual(fn(source.ptr, source.size, source.ptr, source.size) >> 32, 4)
        self.assertEqual(source.bytes(), b'abc')
        self.assertEqual(output.bytes(), bytes(32))
        source.assert_canaries(); output.assert_canaries()

    def test_exact_one_mib_source_extent(self):
        text = 'a' * ((1 << 20) - 3) + '<x>'
        self.assertEqual(self.call('strip_complete_markup', text, capacity=1 << 20), text[:-3])
        self.assertEqual(self.call('scalar_count', text, capacity=0), 1 << 20)
        self.assertEqual(self.call('char_to_byte', text, (1 << 64) - 1, capacity=0), 1 << 20)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--build-original-oracle', type=Path)
    parser.add_argument('--oracle-library', type=Path)
    parser.add_argument('--cargo', default='cargo')
    parser.add_argument('--rustc')
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()
    if args.build_original_oracle:
        from build_text_markup_oracle import build
        args.oracle_library = build(args.build_original_oracle, args.cargo, args.rustc)
    if args.oracle_library:
        os.environ['PIPECAT_MARKUP_ORACLE'] = str(args.oracle_library.resolve())
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(TextMarkupNativeTests))
    if args.report:
        receipt = getattr(getattr(TextMarkupNativeTests, 'lib', None), 'hia_receipt', {})
        report = dict(schema='pipecat.hia.text-markup-test.v1', status='PASS' if result.wasSuccessful() else 'FAIL',
                      tests_run=result.testsRun, errors=len(result.errors), failures=len(result.failures), skipped=len(result.skipped),
                      original_oracle_used=TextMarkupNativeTests.oracle is not None,
                      original_oracle_calls=TextMarkupNativeTests.original_calls,
                      original_source_fixture_calls=TextMarkupNativeTests.fixture_calls,
                      fixture_sha256=hashlib.sha256(FIXTURE.read_bytes()).hexdigest(),
                      source_sha256=receipt.get('source_sha256'), inputs=receipt.get('inputs'),
                      whole_text_crate_rewritten=False)
        args.report.write_text(json.dumps(report, indent=2) + '\n')
    return 0 if result.wasSuccessful() else 1


if __name__ == '__main__':
    raise SystemExit(main())
