"""Bind raw JSON composition to its actual source-built base before native load."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

import native

HIA = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('checked_json_composition_build', HIA / 'tools/build.py')
build = importlib.util.module_from_spec(spec)
spec.loader.exec_module(build)
ENTRY = 'services/bedrock_prepare_json'


class ClosedCoreJsonBuildTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='pipecat-json-core-identity-')
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.root = self.directory / 'hia'
        self.root.mkdir()
        self.material, self.records = build.module_inputs(HIA / (ENTRY + '.hia'), HIA)
        self.plan = json.loads(self.material)
        paths = {'toolchain.lock.json'}
        for row in self.records:
            if 'module' in row:
                paths.update(row['module'] + suffix for suffix in ('.hia', '.abi.json'))
            else:
                paths.add(row['path'])
        self.paths = sorted(paths)
        for relative in self.paths:
            target = self.root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(HIA / relative, target)
        self.entry = self.root / (ENTRY + '.hia')
        self.plan_path = self.root / build.JSON_CORE_PLAN

    def inputs(self):
        return build.module_inputs(self.entry, self.root)

    def save_plan(self, plan):
        self.plan_path.write_bytes(build.json_bytes(plan))

    def test_identity_binds_the_complete_base_without_importing_compiler_or_authors(self):
        before = set(sys.modules)
        self.assertEqual(self.inputs(), (self.material, self.records))
        added = set(sys.modules) - before
        self.assertFalse(any(name == 'hepta' or name.startswith(('hepta.', 'generate_')) for name in added))
        self.assertFalse(self.material.startswith(b'hia-asm'))
        base_material, base_inputs = build.module_inputs(
            self.root / (build.CLOSED_CORE_ENTRY + '.hia'), self.root)
        self.assertEqual(self.records[:len(base_inputs)], base_inputs)
        self.assertEqual(len(self.records), len(base_inputs) + 3)
        self.assertEqual(self.plan['base_composition'], dict(
            profile=build.CLOSED_CORE_PROFILE, module=build.CLOSED_CORE_ENTRY,
            plan=build.CLOSED_CORE_PLAN, material_sha256=hashlib.sha256(base_material).hexdigest(),
            inputs=base_inputs))
        author = self.root / build.JSON_CORE_AUTHOR
        author.write_text('raise RuntimeError("identity must never execute this author")\n')
        changed = json.loads(self.material)
        changed['generator_inputs'][-1]['sha256'] = hashlib.sha256(author.read_bytes()).hexdigest()
        self.save_plan(changed)
        self.assertNotEqual(self.inputs(), (self.material, self.records))

    def test_each_actual_source_abi_author_and_base_plan_is_bound(self):
        for relative in self.paths:
            if relative in (build.JSON_CORE_PLAN, 'toolchain.lock.json'):
                continue
            path = self.root / relative
            original = path.read_bytes()
            with self.subTest(path=relative):
                path.write_bytes(original + b'\n')
                try:
                    with self.assertRaises(ValueError):
                        self.inputs()
                finally:
                    path.write_bytes(original)
        self.assertEqual(self.inputs(), (self.material, self.records))

    def test_profiles_never_implicitly_select_this_composition(self):
        abi_path = self.entry.with_suffix('.abi.json')
        original = json.loads(abi_path.read_bytes())
        for profile in (None, '', 'future-profile', build.CLOSED_CORE_PROFILE, {}, [], 1):
            abi_path.write_bytes(build.json_bytes(dict(original, core_composition=profile)))
            with self.subTest(profile=profile), self.assertRaises(ValueError):
                self.inputs()
        missing = dict(original)
        del missing['core_composition']
        abi_path.write_bytes(build.json_bytes(missing))
        with self.assertRaises(ValueError):
            self.inputs()
        abi_path.write_bytes(build.json_bytes(original))
        other = self.root / 'misplaced.hia'
        other.write_bytes(self.entry.read_bytes())
        other.with_suffix('.abi.json').write_bytes(build.json_bytes(original))
        with self.assertRaises(ValueError):
            build.module_inputs(other, self.root)
        other.with_suffix('.abi.json').write_bytes(build.json_bytes(dict(
            schema='pipecat.hia.abi.v1', dependencies=[ENTRY], borrowed_exports=[])))
        with self.assertRaises(ValueError):
            build.module_inputs(other, self.root)
        base_abi = self.root / (build.CLOSED_CORE_ENTRY + '.abi.json')
        value = json.loads(base_abi.read_bytes())
        del value['core_composition']
        base_abi.write_bytes(build.json_bytes(value))
        with self.assertRaises(ValueError):
            self.inputs()

    def test_base_chain_and_plan_structure_are_checked_from_current_files(self):
        for raw in (self.material + b'\n', b'{"profile":1,"profile":2}', b'[]', b' ' * 1048577):
            self.plan_path.write_bytes(raw)
            with self.assertRaises(ValueError):
                self.inputs()
        self.save_plan(self.plan)
        for key, replacement in [('profile', build.CLOSED_CORE_PROFILE), ('exports', []),
                                  ('base_unit', '../outside'), ('source_units', []),
                                  ('source_inputs', []), ('generator_inputs', [])]:
            changed = json.loads(self.material)
            changed[key] = replacement
            self.save_plan(changed)
            with self.subTest(field=key), self.assertRaises(ValueError):
                self.inputs()
        for key, replacement in [('profile', build.JSON_CORE_PROFILE), ('module', ENTRY),
                                  ('plan', build.JSON_CORE_PLAN), ('material_sha256', '0' * 64),
                                  ('inputs', list(reversed(self.plan['base_composition']['inputs']))),
                                  ('inputs', self.plan['base_composition']['inputs'][:-1])]:
            changed = json.loads(self.material)
            changed['base_composition'][key] = replacement
            self.save_plan(changed)
            with self.subTest(base_field=key), self.assertRaises(ValueError):
                self.inputs()
        self.save_plan(self.plan)
        self.plan_path.unlink()
        with self.assertRaises(OSError):
            self.inputs()

    def test_new_source_and_author_are_unambiguous_ordinary_files(self):
        duplicate = self.entry.with_suffix('.hepta')
        duplicate.write_bytes(self.entry.read_bytes())
        with self.assertRaises(ValueError):
            self.inputs()
        duplicate.unlink()
        shadow = self.root / 'protocol' / Path(build.JSON_CORE_AUTHOR).name
        shadow.write_text('# Not a bound author.\n')
        with self.assertRaisesRegex(ValueError, 'ambiguous composition author'):
            self.inputs()
        shadow.unlink()
        for relative in (ENTRY + '.hia', build.JSON_CORE_AUTHOR, build.JSON_CORE_PLAN):
            path = self.root / relative
            original = path.read_bytes()
            outside = self.directory / ('outside-' + path.name)
            outside.write_bytes(original)
            path.unlink()
            path.symlink_to(outside)
            with self.subTest(path=relative), self.assertRaises(ValueError):
                self.inputs()
            path.unlink()
            path.write_bytes(original)

    def prebuilt_copy(self, name):
        library = native.load_module(ENTRY)
        output = self.directory / name
        stem = output / ENTRY
        stem.parent.mkdir(parents=True)
        shutil.copyfile(library.hia_artifact, stem.with_suffix('.so'))
        stem.with_suffix('.build.json').write_bytes(build.json_bytes(library.hia_receipt))
        return output, stem

    def copied_load(self, output):
        with patch.object(native, 'HIA_ROOT', self.root), patch.object(native, '_MODULES', {}), \
                patch.dict(os.environ, {'PIPECAT_HIA_BUILD_DIR': str(output), 'PIPECAT_HEPTA_ROOT': ''}):
            return native.load_module(ENTRY)

    def test_actual_native_load_needs_no_compiler_and_retains_both_source_receipts(self):
        output, _ = self.prebuilt_copy('loadable')
        receipt = self.copied_load(output).hia_receipt
        self.assertEqual(receipt['build_profile'], build.JSON_CORE_PROFILE)
        self.assertEqual(receipt['inputs'], self.records)
        self.assertEqual(receipt['composition']['final_core_sha256'], receipt['core_sha256'])
        base = receipt['composition']['base_composition']
        self.assertEqual(base['profile'], build.CLOSED_CORE_PROFILE)
        self.assertEqual(base['material_sha256'], self.plan['base_composition']['material_sha256'])
        self.assertEqual(base['source_inputs'], self.plan['base_composition']['inputs'])
        self.assertTrue(receipt['composition']['base_definitions_unchanged'])
        self.assertTrue(receipt['composition']['every_patch_whole_core_verified'])
        self.assertTrue(receipt['composition']['final_whole_core_verified'])
        self.assertFalse(receipt['composition']['native_module_graph_used'])
        self.assertFalse(receipt['self_hosted'])

    def test_rebound_current_and_base_authors_both_invalidate_old_native_receipts(self):
        output, _ = self.prebuilt_copy('stale')
        new_author = self.root / build.JSON_CORE_AUTHOR
        original = new_author.read_bytes()
        new_author.write_bytes(original + b'\n')
        changed = json.loads(self.material)
        changed['generator_inputs'][-1]['sha256'] = hashlib.sha256(new_author.read_bytes()).hexdigest()
        self.save_plan(changed)
        self.assertNotEqual(self.inputs(), (self.material, self.records))
        with self.assertRaisesRegex(RuntimeError, 'receipt does not match'):
            self.copied_load(output)
        new_author.write_bytes(original)
        self.save_plan(self.plan)
        base_author = self.root / build.CLOSED_CORE_AUTHORS[0]
        base_author.write_bytes(base_author.read_bytes() + b'\n')
        base_path = self.root / build.CLOSED_CORE_PLAN
        base_plan = json.loads(base_path.read_bytes())
        base_plan['generator_inputs'][0]['sha256'] = hashlib.sha256(base_author.read_bytes()).hexdigest()
        base_path.write_bytes(build.json_bytes(base_plan))
        with self.assertRaises(ValueError):
            self.inputs()
        base_material, base_inputs = build.module_inputs(
            self.root / (build.CLOSED_CORE_ENTRY + '.hia'), self.root)
        changed = json.loads(self.material)
        changed['base_composition']['material_sha256'] = hashlib.sha256(base_material).hexdigest()
        changed['base_composition']['inputs'] = base_inputs
        changed['generator_inputs'][:-1] = base_plan['generator_inputs']
        self.save_plan(changed)
        self.assertNotEqual(self.inputs(), (self.material, self.records))
        with self.assertRaisesRegex(RuntimeError, 'receipt does not match'):
            self.copied_load(output)

    def test_modified_native_artifact_is_refused_before_loading(self):
        output, stem = self.prebuilt_copy('corrupt')
        artifact = stem.with_suffix('.so')
        raw = artifact.read_bytes()
        artifact.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        with self.assertRaisesRegex(RuntimeError, 'artifact changed'):
            self.copied_load(output)


if __name__ == '__main__':
    unittest.main(verbosity=2)
