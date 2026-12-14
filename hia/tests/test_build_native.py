"""Exercise native source composition and dependency identity admission."""
import ctypes
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

HIA = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('build_contracts', HIA / 'tools/build.py')
build = importlib.util.module_from_spec(spec)
spec.loader.exec_module(build)
LEAF = '''hia-asm.v1 hepta.hia.program.v8 leaf
fn twice(x:u32) -> (u32) effects() entry(entry)
block entry(x:u32)
  two:u32 = const() {"value":2}
  answer:u32 = int.mul.wrap(x,two)
  ret(answer)
end
'''
MAIN = '''hia-asm.v1 hepta.hia.program.v8 entry
fn answer(x:u32) -> (u32) effects() entry(entry)
block entry(x:u32)
  value:u32 = call(x) {"function":"twice"}
  ret(value)
end
'''

class BuildNativeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='pipecat-build-contract-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name) / 'sources'
        self.root.mkdir()
        self.main = self.root / 'main.hia'
        self.main.write_text(MAIN)
        (self.root / 'leaf.hia').write_text(LEAF)
        self.abi = self.main.with_suffix('.abi.json')
        self.manifest(['leaf'])
    def manifest(self, dependencies):
        self.abi.write_text(json.dumps(dict(schema='pipecat.hia.abi.v1', dependencies=dependencies,
                                           borrowed_exports=[], expected_exports=['answer', 'twice'])))
    def test_transitive_bytes_are_bound_and_native_call_executes(self):
        combined, records = build.module_inputs(self.main, self.root)
        self.assertEqual([row['module'] for row in records], ['leaf', 'main'])
        self.assertEqual(combined.count(b'hia-asm.v1'), 1)
        output = Path(self.tmp.name) / 'native'
        result = subprocess.run([sys.executable, '-I', '-B', str(HIA / 'tools/build.py'),
                                 '--hepta', os.environ['PIPECAT_HEPTA_ROOT'], '--source-root', str(self.root),
                                 '--module', 'main', '--output', str(output)], capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = json.loads((output / 'main.build.json').read_text())
        self.assertEqual(receipt['inputs'], records)
        self.assertEqual(receipt['assembled_source_sha256'], build.sha256(combined))
        lib = ctypes.CDLL(str(output / 'main.so'))
        lib.answer.argtypes = [ctypes.c_uint32]; lib.answer.restype = ctypes.c_uint32
        self.assertEqual(lib.answer(21), 42)
        (self.root / 'leaf.hia').write_text(LEAF.replace('"value":2', '"value":3'))
        self.assertNotEqual(build.module_inputs(self.main, self.root)[1], records)
    def test_cycles_missing_and_invalid_names_fail_before_build(self):
        for deps in (['main'], ['missing'], ['../leaf'], ['/leaf'], ['leaf', 'leaf'], ['leaf//bad']):
            self.manifest(deps)
            with self.assertRaises(ValueError): build.module_inputs(self.main, self.root)
    def test_ambiguous_source_and_symlink_are_rejected(self):
        other = self.root / 'leaf.hepta'; other.write_text(LEAF)
        with self.assertRaises(ValueError): build.module_inputs(self.main, self.root)
        other.unlink()
        leaf = self.root / 'leaf.hia'; leaf.unlink()
        outside = Path(self.tmp.name) / 'external.hia'; outside.write_text(LEAF)
        leaf.symlink_to(outside)
        with self.assertRaises(ValueError): build.module_inputs(self.main, self.root)
    def test_scalar_exports_directive_cannot_override_composition_abi(self):
        leaf = self.root / 'leaf.hia'
        leaf.write_text(LEAF.replace('fn twice', 'exports(twice)\nfn twice'))
        with self.assertRaises(ValueError): build.module_inputs(self.main, self.root)

if __name__ == '__main__':
    unittest.main(verbosity=2)
