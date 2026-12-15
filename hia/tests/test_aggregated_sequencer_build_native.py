"""Source custody and native-load controls for the fixed aggregate sequencer Core recipe."""
import hashlib, importlib.util, json, os, shutil, sys, tempfile, unittest
from pathlib import Path
from unittest.mock import patch
import native

HIA = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('checked_sequencer_build', HIA / 'tools/build.py')
build = importlib.util.module_from_spec(spec)
spec.loader.exec_module(build)
ENTRY = 'text/aggregated_sequencer'


class AggregatedSequencerBuildTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='pipecat-sequencer-core-identity-')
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
        self.plan_path = self.root / build.SEQUENCER_CORE_PLAN

    def inputs(self):
        return build.module_inputs(self.entry, self.root)

    def save(self, plan):
        self.plan_path.write_bytes(build.json_bytes(plan))

    def rebound_author(self, plan, index, raw):
        row = plan['generator_inputs'][index]
        (self.root / row['path']).write_bytes(raw)
        row['sha256'] = hashlib.sha256(raw).hexdigest()

    def artifact_copy(self):
        library = native.load_module(ENTRY)
        output = self.directory / 'native'
        stem = output / ENTRY
        stem.parent.mkdir(parents=True)
        for suffix in ('.so', '.build.json'):
            shutil.copyfile(library.hia_artifact.with_suffix(suffix), stem.with_suffix(suffix))
        return output, library

    def prebuilt(self, output):
        with patch.object(native, 'HIA_ROOT', self.root), patch.dict(native._MODULES, {}, clear=True), \
                patch.dict(os.environ, {'PIPECAT_HIA_BUILD_DIR': str(output), 'PIPECAT_HEPTA_ROOT': ''}):
            return native.load_module(ENTRY)

    def test_identity_never_executes_authors_or_imports_compiler(self):
        before = set(sys.modules)
        self.assertEqual(self.inputs(), (self.material, self.records))
        self.assertFalse(any(n == 'hepta' or n.startswith('hepta.') for n in set(sys.modules) - before))
        self.assertEqual([r['module'] for r in self.plan['source_units']], list(build.SEQUENCER_CORE_UNITS))
        changed = json.loads(self.material)
        for i in range(len(changed['generator_inputs'])):
            self.rebound_author(changed, i, b'raise RuntimeError("identity must not execute authors")\n')
        self.save(changed)
        self.assertNotEqual(self.inputs(), (self.material, self.records))

    def test_each_source_abi_and_author_byte_is_bound(self):
        for relative in self.paths:
            if relative in (build.SEQUENCER_CORE_PLAN, 'toolchain.lock.json'):
                continue
            path = self.root / relative
            original = path.read_bytes()
            with self.subTest(path=relative):
                path.write_bytes(original + b'\n')
                try:
                    with self.assertRaises(ValueError): self.inputs()
                finally:
                    path.write_bytes(original)
        self.assertEqual(self.inputs(), (self.material, self.records))

    def test_profile_is_explicit_reserved_and_cannot_be_an_ordinary_dependency(self):
        path = self.entry.with_suffix('.abi.json')
        original = json.loads(path.read_bytes())
        for profile in (None, '', 'unknown', build.CLOSED_CORE_PROFILE, build.JSON_CORE_PROFILE, build.TTS_CORE_PROFILE, {}, [], 1):
            path.write_bytes(build.json_bytes(dict(original, core_composition=profile)))
            with self.subTest(profile=profile), self.assertRaises(ValueError): self.inputs()
        path.write_bytes(build.json_bytes(original))
        other = self.root / 'misplaced.hia'
        other.write_bytes(self.entry.read_bytes())
        other.with_suffix('.abi.json').write_bytes(build.json_bytes(original))
        with self.assertRaises(ValueError): build.module_inputs(other, self.root)
        other.with_suffix('.abi.json').write_bytes(build.json_bytes(dict(
            schema='pipecat.hia.abi.v1', dependencies=[ENTRY], borrowed_exports=[])))
        with self.assertRaises(ValueError): build.module_inputs(other, self.root)
        missing = dict(original)
        del missing['core_composition']
        path.write_bytes(build.json_bytes(missing))
        with self.assertRaises(ValueError): self.inputs()
        with self.assertRaises(ValueError): build.module_inputs(other, self.root)

    def test_plan_and_all_three_closed_unit_identities_are_checked(self):
        for raw in (self.material + b'\n', b'{"profile":1,"profile":2}', b'[]', b' ' * 1048577):
            self.plan_path.write_bytes(raw)
            with self.assertRaises(ValueError): self.inputs()
        for key, value in [('profile', 'wrong'), ('base_unit', '../outside'), ('exports', []),
                           ('source_units', []), ('source_inputs', []), ('generator_inputs', []), ('driver', {})]:
            changed = json.loads(self.material)
            changed[key] = value
            self.save(changed)
            with self.subTest(field=key), self.assertRaises(ValueError): self.inputs()
        for index in range(len(build.SEQUENCER_CORE_UNITS)):
            for key in ('source_sha256', 'source_bytes', 'source_lines', 'inputs'):
                changed = json.loads(self.material)
                changed['source_units'][index][key] = []
                self.save(changed)
                with self.subTest(unit=index, field=key), self.assertRaises(ValueError): self.inputs()
        self.save(self.plan)
        self.assertEqual(self.inputs(), (self.material, self.records))

    def test_symlinks_source_ambiguity_and_author_shadowing_are_refused(self):
        for relative in (ENTRY + '.hia', ENTRY + '.abi.json', build.SEQUENCER_CORE_PLAN, build.SEQUENCER_CORE_AUTHORS[0]):
            path = self.root / relative
            original = path.read_bytes()
            outside = self.directory / 'outside'
            outside.write_bytes(original)
            path.unlink()
            path.symlink_to(outside)
            try:
                with self.subTest(path=relative), self.assertRaises(ValueError): self.inputs()
            finally:
                path.unlink()
                path.write_bytes(original)
        alternative = self.entry.with_suffix('.hepta')
        alternative.write_bytes(self.entry.read_bytes())
        with self.assertRaises(ValueError): self.inputs()
        alternative.unlink()
        shadow = self.root / 'services' / Path(build.SEQUENCER_CORE_AUTHORS[0]).name
        shadow.parent.mkdir(exist_ok=True)
        shadow.write_text('raise RuntimeError("must not import a shadow")\n')
        with self.assertRaises(ValueError): self.inputs()

    def test_only_fixed_composer_executes_and_origin_is_bound(self):
        name = build.SEQUENCER_CORE_COMPOSER
        with patch.dict(sys.modules, {name: object()}), self.assertRaises(ValueError):
            build._load_composition_author(self.root, self.records, build.SEQUENCER_CORE_PROFILE)
        changed = json.loads(self.material)
        for i in range(1, len(changed['generator_inputs'])):
            self.rebound_author(changed, i, b'raise RuntimeError("data author must not execute")\n')
        self.save(changed)
        _, records = self.inputs()
        with patch.dict(sys.modules):
            module = build._load_composition_author(self.root, records, build.SEQUENCER_CORE_PROFILE)
            self.assertEqual(module.__file__, str(self.root / build.SEQUENCER_CORE_AUTHORS[0]))
            self.assertTrue(callable(module.compose_core))
        path = self.root / build.SEQUENCER_CORE_AUTHORS[0]
        self.rebound_author(changed, 0, path.read_bytes() + b'\n__file__="changed-origin"\n')
        self.save(changed)
        _, records = self.inputs()
        with patch.dict(sys.modules), self.assertRaises(ValueError):
            build._load_composition_author(self.root, records, build.SEQUENCER_CORE_PROFILE)

    def test_prebuilt_native_load_needs_no_compiler(self):
        output, original = self.artifact_copy()
        before = set(sys.modules)
        loaded = self.prebuilt(output)
        self.assertFalse(any(n == 'hepta' or n.startswith('hepta.') for n in set(sys.modules) - before))
        self.assertEqual(loaded.hia_receipt, original.hia_receipt)
        self.assertEqual(loaded.hia_receipt['build_profile'], build.SEQUENCER_CORE_PROFILE)
        self.assertFalse(loaded.hia_receipt['self_hosted'])
        self.assertTrue(loaded.hia_receipt['composition']['retained_definitions_unchanged'])

    def test_rebound_author_and_modified_binary_cannot_reuse_a_prebuilt_library(self):
        output, _ = self.artifact_copy()
        changed = json.loads(self.material)
        path = self.root / build.SEQUENCER_CORE_AUTHORS[-1]
        self.rebound_author(changed, -1, path.read_bytes() + b'\n')
        self.save(changed)
        self.assertNotEqual(self.inputs(), (self.material, self.records))
        with patch.object(native.C, 'CDLL', side_effect=AssertionError('stale binary reached loader')):
            with self.assertRaises(RuntimeError): self.prebuilt(output)
        shutil.copyfile(HIA / build.SEQUENCER_CORE_AUTHORS[-1], path)
        self.save(self.plan)
        library = (output / ENTRY).with_suffix('.so')
        library.write_bytes(library.read_bytes() + b'\0')
        with patch.object(native.C, 'CDLL', side_effect=AssertionError('modified binary reached loader')):
            with self.assertRaises(RuntimeError): self.prebuilt(output)


if __name__ == '__main__':
    unittest.main()
