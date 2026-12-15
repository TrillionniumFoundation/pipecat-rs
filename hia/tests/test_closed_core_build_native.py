"""Check explicit composition identity and reject stale prebuilt native owners."""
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
spec = importlib.util.spec_from_file_location('checked_composition_build', HIA / 'tools/build.py')
build = importlib.util.module_from_spec(spec)
spec.loader.exec_module(build)
ENTRY = 'services/bedrock_prepare'


class ClosedCoreBuildTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='pipecat-closed-core-identity-')
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.root = self.directory / 'hia'
        self.root.mkdir()
        self.material, self.records = build.module_inputs(HIA / (ENTRY + '.hia'), HIA)
        self.plan = json.loads(self.material)
        self.paths = []
        for row in self.plan['source_inputs']:
            self.paths.extend(row['module'] + suffix for suffix in ('.hia', '.abi.json'))
        self.paths.extend(row['path'] for row in self.plan['generator_inputs'])
        self.paths += [build.CLOSED_CORE_PLAN, 'toolchain.lock.json']
        for relative in self.paths:
            target = self.root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(HIA / relative, target)
        self.entry = self.root / (ENTRY + '.hia')

    def inputs(self):
        return build.module_inputs(self.entry, self.root)

    def save_abi(self, value):
        self.entry.with_suffix('.abi.json').write_bytes(build.json_bytes(value))

    def test_identity_is_independent_of_compiler_imports_and_build_outputs(self):
        before = set(sys.modules)
        self.assertEqual(self.inputs(), (self.material, self.records))
        added = set(sys.modules) - before
        self.assertFalse(any(name == 'hepta' or name.startswith(('hepta.', 'generate_')) for name in added))
        self.assertEqual(json.loads(self.material)['schema'], 'pipecat.hia.checked-core-composition.v1')
        self.assertFalse(self.material.startswith(b'hia-asm'))
        # Even an author with a fatal top-level instruction is only read here.
        # Its changed bytes and plan must change the prebuilt identity.
        author = self.root / build.CLOSED_CORE_AUTHORS[0]
        author.write_text('raise RuntimeError("identity must never execute authors")\n')
        changed = json.loads(self.material)
        changed['generator_inputs'][0]['sha256'] = hashlib.sha256(author.read_bytes()).hexdigest()
        (self.root / build.CLOSED_CORE_PLAN).write_bytes(build.json_bytes(changed))
        changed_material, changed_records = self.inputs()
        self.assertNotEqual(changed_material, self.material)
        self.assertNotEqual(changed_records, self.records)

    def test_each_source_abi_and_author_mutation_invalidates_the_plan(self):
        for relative in self.paths:
            if relative in (build.CLOSED_CORE_PLAN, 'toolchain.lock.json'):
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

    def test_missing_unknown_and_misplaced_profiles_never_fall_back(self):
        original = json.loads(self.entry.with_suffix('.abi.json').read_bytes())
        for profile in (None, '', 'future-profile', {}, [], 1):
            value = dict(original, core_composition=profile)
            self.save_abi(value)
            with self.subTest(profile=profile), self.assertRaises(ValueError):
                self.inputs()
        value = dict(original)
        del value['core_composition']
        self.save_abi(value)
        with self.assertRaises(ValueError):
            self.inputs()
        self.save_abi(original)
        misplaced = self.root / 'misplaced.hia'
        misplaced.write_bytes(self.entry.read_bytes())
        misplaced.with_suffix('.abi.json').write_bytes(build.json_bytes(original))
        with self.assertRaises(ValueError):
            build.module_inputs(misplaced, self.root)
        misplaced.with_suffix('.abi.json').write_bytes(build.json_bytes(dict(
            schema='pipecat.hia.abi.v1', dependencies=[ENTRY], borrowed_exports=[])))
        with self.assertRaises(ValueError):
            build.module_inputs(misplaced, self.root)

    def test_unlisted_same_name_author_files_are_refused(self):
        for relative in build.CLOSED_CORE_AUTHORS:
            parent = 'protocol' if relative.startswith('services/') else 'services'
            extra = self.root / parent / Path(relative).name
            self.assertFalse(extra.exists())
            extra.write_text('# Independent module with the same basename.\n')
            try:
                with self.subTest(path=str(extra)), self.assertRaisesRegex(ValueError, 'ambiguous composition author'):
                    self.inputs()
            finally:
                extra.unlink()
        self.assertEqual(self.inputs(), (self.material, self.records))

    def test_plan_canonical_identity_and_ordinary_file_contract(self):
        path = self.root / build.CLOSED_CORE_PLAN
        for raw in (self.material + b'\n', b'{"profile":1,"profile":2}', b'[]', b' ' * 1048577):
            path.write_bytes(raw)
            with self.assertRaises(ValueError):
                self.inputs()
        path.write_bytes(self.material)
        for key, replacement in [('source_inputs', []), ('generator_inputs', []),
                                  ('source_units', list(reversed(self.plan['source_units']))),
                                  ('exports', []), ('base_unit', '../outside')]:
            changed = dict(self.plan)
            changed[key] = replacement
            path.write_bytes(build.json_bytes(changed))
            with self.subTest(field=key), self.assertRaises(ValueError):
                self.inputs()
        path.write_bytes(self.material)
        duplicate = self.entry.with_suffix('.hepta')
        duplicate.write_bytes(self.entry.read_bytes())
        with self.assertRaises(ValueError):
            self.inputs()
        duplicate.unlink()
        helper = self.root / build.CLOSED_CORE_AUTHORS[1]
        outside = self.directory / 'outside.py'
        shutil.copyfile(helper, outside)
        helper.unlink()
        helper.symlink_to(outside)
        with self.assertRaises(ValueError):
            self.inputs()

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

    def test_prebuilt_loading_needs_no_compiler_and_preserves_explicit_claims(self):
        output, _ = self.prebuilt_copy('loadable')
        library = self.copied_load(output)
        receipt = library.hia_receipt
        self.assertEqual(receipt['build_profile'], build.CLOSED_CORE_PROFILE)
        self.assertEqual(receipt['input_encoding'], 'pipecat.hia.checked-core-composition.v1')
        self.assertEqual(receipt['composition']['final_core_sha256'], receipt['core_sha256'])
        self.assertTrue(receipt['composition']['every_patch_whole_core_verified'])
        self.assertTrue(receipt['composition']['final_whole_core_verified'])
        self.assertFalse(receipt['composition']['native_module_graph_used'])
        self.assertTrue(receipt['hosted_build_driver'])
        self.assertFalse(receipt['self_hosted'])

    def test_validly_rebound_author_cannot_load_an_old_native_receipt(self):
        output, _ = self.prebuilt_copy('stale')
        author = self.root / build.CLOSED_CORE_AUTHORS[0]
        author.write_bytes(author.read_bytes() + b'\n')
        changed = json.loads(self.material)
        changed['generator_inputs'][0]['sha256'] = hashlib.sha256(author.read_bytes()).hexdigest()
        (self.root / build.CLOSED_CORE_PLAN).write_bytes(build.json_bytes(changed))
        self.assertNotEqual(self.inputs(), (self.material, self.records))
        with self.assertRaisesRegex(RuntimeError, 'receipt does not match'):
            self.copied_load(output)

    def test_modified_native_artifact_is_rejected_before_loading(self):
        output, stem = self.prebuilt_copy('corrupt')
        artifact = stem.with_suffix('.so')
        raw = artifact.read_bytes()
        artifact.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        with self.assertRaisesRegex(RuntimeError, 'artifact changed'):
            self.copied_load(output)


if __name__ == '__main__':
    unittest.main(verbosity=2)
