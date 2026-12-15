#!/usr/bin/env python3
"""Execute original serde Value-to-Context extraction and retain typed witnesses."""
from __future__ import annotations
import argparse, ctypes as C, gzip, hashlib, json, os, shutil, struct, subprocess, tomllib
from pathlib import Path
from context_value_cases import cases, wire, input_digest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
LOCK = ROOT / 'rust/Cargo.lock'
BRIDGE = HERE / 'context_value_oracle.rs'
RELEASE = '1.99.1'
SCHEMA = 'pipecat.hia.context-value-original.v1'
FIXTURE_SCHEMA = 'pipecat.hia.context-value-fixture.v1'
SCHEMA_ERROR = 0x80000c03
SUPPORT = ['context_value_cases.py', 'context_cases.py', 'context_fixture.py', 'value_forest_fixture.py']

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def sources():
    paths = [ROOT / 'rust/Cargo.toml', LOCK]
    for name in ('pipecat-core', 'pipecat-services'):
        directory = ROOT / 'rust/crates' / name
        paths.extend([directory / 'Cargo.toml', *sorted(directory.rglob('*.rs'))])
    return [{'path': p.relative_to(ROOT).as_posix(), 'sha256': digest(p)} for p in paths]

def support():
    return {name: digest(HERE / name) for name in SUPPORT}

def locked():
    return {(p['name'], p['version']): (p.get('source'), p.get('checksum'))
            for p in tomllib.loads(LOCK.read_text())['package']}

def dependencies(path):
    pins = locked(); output = []
    for row in tomllib.loads(Path(path).read_text())['package']:
        if row['name'] == 'context-value-original':
            continue
        if pins.get((row['name'], row['version'])) != (row.get('source'), row.get('checksum')):
            raise ValueError('original dependency drift: ' + repr(row))
        output.append(row)
    return output

def validate_receipt(receipt):
    if (receipt['schema'] != SCHEMA or receipt['source_snapshot'] != sources()
            or receipt['bridge_sha256'] != digest(BRIDGE)
            or receipt['builder_sha256'] != digest(__file__)
            or receipt['support_sha256'] != support()
            or receipt['rust_release'] != RELEASE
            or receipt['production_dependency'] is not False):
        raise ValueError('original Context Value source identity changed')
    pins = locked()
    for row in receipt['dependencies']:
        if pins.get((row['name'], row['version'])) != (row.get('source'), row.get('checksum')):
            raise ValueError('original Context Value dependency changed')
    return receipt

def bind(path):
    library = C.CDLL(str(path))
    library.oracle_context_value.argtypes = [C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64,
                                           C.c_uint32, C.c_void_p, C.c_uint64]
    library.oracle_context_value.restype = C.c_uint64
    return library

def load(path):
    path = Path(path).resolve(strict=True)
    receipt = validate_receipt(json.loads(path.with_name('context-value-original.build.json').read_text()))
    if receipt['artifact_sha256'] != digest(path):
        raise ValueError('original Context Value binary changed')
    library = bind(path); library.receipt = receipt
    return library

def wire_digest(nodes, strings, root):
    h = hashlib.sha256()
    for data in (nodes, strings, struct.pack('<I', root)):
        h.update(struct.pack('<Q', len(data))); h.update(data)
    return h.hexdigest()

def observation_digest(observations):
    return hashlib.sha256(json.dumps(observations, sort_keys=True, separators=(',', ':')).encode()).hexdigest()

def execution(observations):
    count = len(observations)
    schema_success = sum(row['schema_status'] == 0 for row in observations)
    valid = sum(row['schema_status'] == 0 and row['validation'] == 0 for row in observations)
    return dict(cases=count, schema_success=schema_success, valid_contexts=valid,
                original_conversion_calls=count + schema_success,
                original_validation_calls=2 * schema_success,
                observations_sha256=observation_digest(observations))

def validate_fixture(value):
    if value['schema'] != FIXTURE_SCHEMA:
        raise ValueError('unknown original Context Value fixture')
    validate_receipt(value['receipt'])
    rows = cases(); observed = value['observations']
    if value['cases_sha256'] != input_digest(rows) or len(observed) != len(rows):
        raise ValueError('original Context Value input set changed')
    for (label, context), row in zip(rows, observed, strict=True):
        if row['label'] != label or row['input_sha256'] != wire_digest(*wire(context)):
            raise ValueError('original Context Value input identity changed')
        if row['schema_status'] not in (0, SCHEMA_ERROR):
            raise ValueError('unexpected original schema status')
        if row['schema_status']:
            if row['validation'] is not None or row['witness'] is not None:
                raise ValueError('schema failure cannot carry a Context witness')
        elif row['validation'] != 0 and row['validation'] not in range(0x80000b10, 0x80000b21):
            raise ValueError('unexpected original Context validation status')
    if value['receipt']['execution'] != execution(observed):
        raise ValueError('original Context Value observations differ from execution receipt')
    return value

def observe(library, nodes, strings, root):
    n, s = C.create_string_buffer(nodes), C.create_string_buffer(strings)
    result = library.oracle_context_value(n, len(nodes), s, len(strings), root, None, 0)
    if result == SCHEMA_ERROR:
        return dict(schema_status=SCHEMA_ERROR, validation=None, witness=None)
    if not 0 < result <= 64 * 1024 * 1024:
        raise ValueError('unexpected original oracle result: ' + str(result))
    out = C.create_string_buffer(result + 19); C.memset(out, 0xa5, result + 19)
    count = library.oracle_context_value(n, len(nodes), s, len(strings), root, out, result)
    if count != result or bytes(out)[result:] != b'\xa5' * 19:
        raise ValueError('original witness output extent changed')
    if bytes(n)[:len(nodes)] != nodes or bytes(s)[:len(strings)] != strings:
        raise ValueError('original oracle mutated source values')
    witness = json.loads(bytes(out)[:result])
    return dict(schema_status=0, validation=witness['validation'], witness=witness['context'])

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--cargo', required=True)
    parser.add_argument('--rustc', required=True)
    parser.add_argument('--fixture', type=Path, required=True)
    parser.add_argument('--prefetch', action='store_true', help='Fetch locked test dependencies before the offline build')
    args = parser.parse_args(); out = args.output.resolve()
    if out.exists() or out.is_relative_to(ROOT):
        parser.error('--output must be a new directory outside the repository')
    cargo, rustc = Path(args.cargo).resolve(strict=True), Path(args.rustc).resolve(strict=True)
    version = subprocess.check_output([str(rustc), '-vV'], text=True)
    if 'release: ' + RELEASE + '\n' not in version or 'host: x86_64-unknown-linux-gnu\n' not in version:
        raise ValueError('wrong original Linux x86-64 Rust version')
    snapshot, helpers, bridgehash, builderhash = sources(), support(), digest(BRIDGE), digest(__file__)
    (out / 'src').mkdir(parents=True)
    shutil.copyfile(BRIDGE, out / 'src/lib.rs'); shutil.copyfile(LOCK, out / 'Cargo.lock')
    manifest = '[package]\nname="context-value-original"\nversion="0.0.0"\nedition="2021"\n[workspace]\n[lib]\ncrate-type=["cdylib"]\n[dependencies]\n'
    for name in ('pipecat-core', 'pipecat-services'):
        manifest += name + '={path=' + json.dumps(str(ROOT / 'rust/crates' / name)) + '}\n'
    manifest += 'serde_json="=1.0.151"\n[profile.release]\nopt-level=2\npanic="abort"\n'
    (out / 'Cargo.toml').write_text(manifest)
    env = dict(os.environ, RUSTC=str(rustc), CARGO_TARGET_DIR=str(out / 'target'))
    def run(command, prefix, timeout):
        result = subprocess.run(command, cwd=out, env=env, capture_output=True, text=True, timeout=timeout)
        (out / (prefix + '.stdout.log')).write_text(result.stdout)
        (out / (prefix + '.stderr.log')).write_text(result.stderr)
        if result.returncode:
            raise RuntimeError(result.stderr or result.stdout)
    if args.prefetch:
        run([str(cargo), 'fetch'], 'fetch', 300)
        dependencies(out / 'Cargo.lock')
    command = [str(cargo), 'build', '--release', '--offline']
    if args.prefetch:
        command.append('--locked')
    run(command, 'cargo', 600)
    deps = dependencies(out / 'Cargo.lock')
    if (snapshot != sources() or helpers != support() or bridgehash != digest(BRIDGE)
            or builderhash != digest(__file__)):
        raise ValueError('original oracle inputs changed during build')
    artifact = out / 'libcontext_value_original.so'
    shutil.copyfile(out / 'target/release/libcontext_value_original.so', artifact)
    receipt = dict(schema=SCHEMA, source_snapshot=snapshot, support_sha256=helpers,
                   bridge_sha256=bridgehash, builder_sha256=builderhash,
                   artifact_sha256=digest(artifact), dependencies=deps, rust_release=RELEASE,
                   rustc_verbose=version, rustc_sha256=digest(rustc), cargo_sha256=digest(cargo),
                   production_dependency=False, command=command,
                   source_transform='None: complete original pipecat-services/core crates compiled unchanged')
    record = out / 'context-value-original.build.json'
    record.write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n')
    library = load(artifact); rows = cases(); observed = []
    for label, context in rows:
        buffers = wire(context)
        observed.append(dict(label=label, input_sha256=wire_digest(*buffers), **observe(library, *buffers)))
    if (snapshot != sources() or helpers != support() or bridgehash != digest(BRIDGE)
            or builderhash != digest(__file__) or digest(artifact) != receipt['artifact_sha256']):
        raise ValueError('original inputs or artifact changed during execution')
    receipt['execution'] = execution(observed)
    record.write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n')
    fixture = dict(schema=FIXTURE_SCHEMA, receipt=receipt, cases_sha256=input_digest(rows), observations=observed)
    validate_fixture(fixture)
    args.fixture.parent.mkdir(parents=True, exist_ok=True)
    args.fixture.write_bytes(gzip.compress((json.dumps(fixture, sort_keys=True, separators=(',', ':')) + '\n').encode(), mtime=0))
    print(json.dumps(dict(status='PASS', artifact=str(artifact), fixture=str(args.fixture),
                         fixture_sha256=digest(args.fixture), **receipt['execution'])), flush=True)

if __name__ == '__main__':
    main()
