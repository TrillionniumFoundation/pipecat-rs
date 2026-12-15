#!/usr/bin/env python3
"""Build and execute unchanged full-crate WordCompletionTracker as test-only evidence."""
from __future__ import annotations
import argparse, collections, ctypes as C, gzip, hashlib, json, os, shutil, subprocess, tomllib
from pathlib import Path
from word_completion_cases import cases, wire, input_digest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
LOCK = ROOT / 'rust/Cargo.lock'
BRIDGE = HERE / 'word_completion_oracle.rs'
RELEASE = '1.99.1'
PACKAGE = 'word-completion-original'
CRATES = ('pipecat-core', 'pipecat-text')
SUPPORT = ['word_completion_cases.py']
SCHEMA = 'pipecat.hia.word-completion-original.v1'
FIXTURE_SCHEMA = 'pipecat.hia.word-completion-fixture.v1'
ENTRY = 'pipecat_text::WordCompletionTracker'

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def sources():
    paths = {ROOT / 'rust/Cargo.toml', LOCK, ROOT / 'rust/crates/pipecat-text/tests/fixtures/alignment_source_traces.json'}
    for name in CRATES:
        directory = ROOT / 'rust/crates' / name
        paths.add(directory / 'Cargo.toml'); paths.update(directory.rglob('*.rs'))
    return [dict(path=path.relative_to(ROOT).as_posix(), sha256=digest(path)) for path in sorted(paths)]

def support():
    return {name: digest(HERE / name) for name in SUPPORT}

def locked():
    return {(row['name'], row['version']): (row.get('source'), row.get('checksum'))
            for row in tomllib.loads(LOCK.read_text())['package']}

def validate_dependencies(rows):
    pins = locked()
    names = set()
    for row in rows:
        key = row['name'], row['version']; names.add(row['name'])
        if key not in pins or pins[key] != (row.get('source'), row.get('checksum')):
            raise ValueError('original text dependency drift: ' + repr(row))
    if not set(CRATES).issubset(names) or 'serde_json' not in names:
        raise ValueError('original complete crate dependency graph is missing')
    return rows

def dependencies(path):
    packages = tomllib.loads(Path(path).read_text())['package']
    bridge = [row for row in packages if row['name'] == PACKAGE]
    if len(bridge) != 1 or bridge[0]['version'] != '0.0.0' or bridge[0].get('source'):
        raise ValueError('unexpected test-only bridge identity')
    return validate_dependencies([row for row in packages if row['name'] != PACKAGE])

def validate_receipt(receipt):
    if (receipt['schema'] != SCHEMA or receipt['source_snapshot'] != sources()
            or receipt['bridge_sha256'] != digest(BRIDGE)
            or receipt['builder_sha256'] != digest(__file__)
            or receipt['support_sha256'] != support()
            or receipt['rust_release'] != RELEASE
            or receipt['original_entry'] != ENTRY
            or receipt['original_complete_crates'] != list(CRATES)
            or receipt['source_transform'] != 'none'
            or receipt['production_dependency'] is not False):
        raise ValueError('original WordCompletionTracker source identity changed')
    validate_dependencies(receipt['dependencies'])
    if '--locked' not in receipt['command'] or '--offline' not in receipt['command']:
        raise ValueError('original tracker was not compiled with locked offline dependencies')
    return receipt

def bind(path):
    library = C.CDLL(str(path))
    library.oracle_word_completion.argtypes = [C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
    library.oracle_word_completion.restype = C.c_uint64
    return library

def load(path):
    path = Path(path).resolve(strict=True)
    receipt = validate_receipt(json.loads(path.with_name('word_completion_original.build.json').read_text()))
    if receipt['artifact_sha256'] != digest(path):
        raise ValueError('original WordCompletionTracker binary changed')
    library = bind(path); library.receipt = receipt
    return library

def validate_observation(value):
    if value.get('ok') is False:
        if set(value) != {'ok', 'error', 'map_events'} or not isinstance(value['error'], str):
            raise ValueError('malformed original tracker creation error')
    elif value.get('ok') is True:
        if set(value) != {'ok', 'initial', 'events', 'final', 'map_events'} or not isinstance(value['events'], list):
            raise ValueError('malformed original tracker trace')
        for state in [value['initial'], value['final']] + [row['snapshot'] for row in value['events']]:
            if not isinstance(state, dict) or set(state) != {'generation','complete','has_unreported_text','last','accumulated_user','remaining_user','accumulated_tts','remaining_tts','accumulated_llm','remaining_llm','map'}:
                raise ValueError('malformed original tracker snapshot')
        for row in value['events']:
            result = row['result']
            if set(row) != {'result','snapshot'} or type(result.get('ok')) is not bool:
                raise ValueError('malformed original tracker operation')
            if result['ok'] is False and (set(result) != {'ok','error'} or not isinstance(result['error'],str)):
                raise ValueError('malformed original tracker operation error')
    else:
        raise ValueError('request did not enter original tracker: ' + repr(value))
    if type(value['map_events']) is not int or value['map_events'] < 0:
        raise ValueError('invalid original map event count')
    return value

def observe(library, source):
    if not isinstance(source, bytes): source = wire(source)
    data = C.create_string_buffer(source)
    length = library.oracle_word_completion(data, len(source), None, 0)
    if not 0 < length <= 64 * 1024 * 1024:
        raise ValueError('unexpected original tracker transport result: ' + str(length))
    output = C.create_string_buffer(length + 19); C.memset(output, 0xa5, length + 19)
    written = library.oracle_word_completion(data, len(source), output, length)
    if written != length or bytes(output)[length:] != b'\xa5' * 19:
        raise ValueError('original tracker witness extent changed')
    if bytes(data)[:len(source)] != source:
        raise ValueError('original tracker transport mutated source')
    return validate_observation(json.loads(bytes(output)[:length]))

def observation_digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(',', ':')).encode()).hexdigest()

def execution(rows):
    count=len(rows);created=sum(row['result']['ok'] for row in rows)
    events=sum(len(row['result']['events']) for row in rows if row['result']['ok'])
    errors=collections.Counter()
    for row in rows:
        result=row['result']
        if not result['ok']:errors['create/'+result['error']]+=1
        else:
            for event in result['events']:
                if not event['result']['ok']:errors['event/'+event['result']['error']]+=1
    return dict(cases=count,created=created,creation_errors=count-created,input_errors=0,
                original_trace_calls=2*count,original_constructions=2*count,
                original_map_advance_calls=2*sum(row['result']['map_events'] for row in rows),
                retained_events=events,retained_snapshots=2*created+events,
                original_event_calls=2*events,original_snapshot_calls=2*(2*created+events),
                errors=dict(sorted(errors.items())),observations_sha256=observation_digest(rows))

def validate_fixture(value):
    if value['schema'] != FIXTURE_SCHEMA:
        raise ValueError('unknown original WordCompletionTracker fixture')
    validate_receipt(value['receipt'])
    inputs = cases(); observed = value['observations']
    if value['cases_sha256'] != input_digest(inputs) or len(observed) != len(inputs):
        raise ValueError('original WordCompletionTracker input set changed')
    for (label, case), row in zip(inputs, observed, strict=True):
        if (set(row) != {'label', 'input_sha256', 'result'} or row['label'] != label
                or row['input_sha256'] != hashlib.sha256(wire(case)).hexdigest()):
            raise ValueError('original WordCompletionTracker input identity changed')
        validate_observation(row['result'])
    if value['receipt']['execution'] != execution(observed):
        raise ValueError('original tracker observations differ from execution receipt')
    return value

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--cargo', type=Path, required=True)
    parser.add_argument('--rustc', type=Path, required=True)
    parser.add_argument('--fixture', type=Path, required=True)
    parser.add_argument('--prefetch', action='store_true', help='fetch test-only dependencies before the locked offline build')
    args = parser.parse_args(); out = args.output.resolve()
    if out.exists() or out.is_relative_to(ROOT):
        parser.error('--output must be a new directory outside the repository')
    if args.fixture.exists(): parser.error('--fixture must be new')
    cargo, rustc = args.cargo.resolve(strict=True), args.rustc.resolve(strict=True)
    version = subprocess.check_output([str(rustc), '-vV'], text=True, timeout=30)
    if 'release: ' + RELEASE + '\n' not in version or 'host: x86_64-unknown-linux-gnu\n' not in version:
        raise ValueError('wrong original Linux x86-64 Rust version')
    snapshot, helpers = sources(), support()
    bridgehash, builderhash = digest(BRIDGE), digest(__file__)
    (out / 'src').mkdir(parents=True)
    shutil.copyfile(BRIDGE, out / 'src/lib.rs'); shutil.copyfile(LOCK, out / 'Cargo.lock')
    versions = [version for name, version in locked() if name == 'serde_json']
    if len(versions) != 1: raise ValueError('ambiguous original serde_json lock')
    manifest = '[package]\nname="' + PACKAGE + '"\nversion="0.0.0"\nedition="2021"\n[workspace]\n[lib]\ncrate-type=["cdylib"]\n[dependencies]\n'
    for name in CRATES:
        manifest += name + '={path=' + json.dumps(str(ROOT / 'rust/crates' / name)) + '}\n'
    manifest += 'serde_json="=' + versions[0] + '"\n[profile.release]\nopt-level=2\npanic="abort"\n'
    (out / 'Cargo.toml').write_text(manifest)
    env = dict(os.environ, RUSTC=str(rustc), CARGO_TARGET_DIR=str(out / 'target'))
    def run(command, prefix, timeout):
        result = subprocess.run(command, cwd=out, env=env, capture_output=True, text=True, timeout=timeout)
        (out / (prefix + '.stdout.log')).write_text(result.stdout)
        (out / (prefix + '.stderr.log')).write_text(result.stderr)
        if result.returncode: raise RuntimeError(result.stderr or result.stdout)
        return result.stdout
    if args.prefetch:
        run([str(cargo), 'fetch'], 'fetch', 600)
    else:
        run([str(cargo), 'metadata', '--offline', '--format-version', '1'], 'resolve', 120)
    deps = dependencies(out / 'Cargo.lock')
    resolved_hash = digest(out / 'Cargo.lock')
    command = [str(cargo), 'build', '--release', '--locked', '--offline']
    run(command, 'cargo', 900)
    if dependencies(out / 'Cargo.lock') != deps or digest(out / 'Cargo.lock') != resolved_hash:
        raise ValueError('original dependency lock changed during build')
    metadata = json.loads(run([str(cargo), 'metadata', '--locked', '--offline', '--format-version', '1'], 'metadata', 120))
    if (snapshot != sources() or helpers != support() or bridgehash != digest(BRIDGE)
            or builderhash != digest(__file__)):
        raise ValueError('original oracle inputs changed during build')
    artifact = out / 'libword_completion_original.so'
    shutil.copyfile(out / 'target/release/libword_completion_original.so', artifact)
    receipt = dict(schema=SCHEMA, source_snapshot=snapshot, support_sha256=helpers,
                   bridge_sha256=bridgehash, builder_sha256=builderhash,
                   artifact_sha256=digest(artifact), manifest_sha256=digest(out / 'Cargo.toml'),
                   resolved_lock_sha256=resolved_hash, dependencies=deps,
                   resolved_features=metadata['resolve']['nodes'], rust_release=RELEASE,
                   rustc_verbose=version, rustc_sha256=digest(rustc), cargo_sha256=digest(cargo),
                   production_dependency=False, original_entry=ENTRY,
                   original_complete_crates=list(CRATES), source_transform='none', command=command)
    record = out / 'word_completion_original.build.json'
    record.write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n')
    library = load(artifact); inputs = cases(); observed = []
    for label, case in inputs:
        try: result = observe(library, case)
        except Exception as error: raise ValueError('original case ' + label + ': ' + str(error)) from error
        observed.append(dict(label=label, input_sha256=hashlib.sha256(wire(case)).hexdigest(), result=result))
    if (snapshot != sources() or helpers != support() or bridgehash != digest(BRIDGE)
            or builderhash != digest(__file__) or digest(artifact) != receipt['artifact_sha256']):
        raise ValueError('original inputs or artifact changed during execution')
    receipt['execution'] = execution(observed)
    record.write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n')
    fixture = dict(schema=FIXTURE_SCHEMA, receipt=receipt, cases_sha256=input_digest(inputs), observations=observed)
    validate_fixture(fixture)
    args.fixture.parent.mkdir(parents=True, exist_ok=True)
    args.fixture.write_bytes(gzip.compress((json.dumps(fixture, sort_keys=True, separators=(',', ':')) + '\n').encode(), mtime=0))
    print(json.dumps(dict(status='PASS', artifact=str(artifact), fixture=str(args.fixture),
                         fixture_sha256=digest(args.fixture), **receipt['execution'])), flush=True)

if __name__ == '__main__': main()
