#!/usr/bin/env python3
"""Build unchanged public Token-mode aggregator methods as test-only evidence."""
from __future__ import annotations
import argparse, collections, ctypes as C, gzip, hashlib, json, os, shutil, subprocess, tomllib
from pathlib import Path
from token_aggregator_cases import cases, wire, input_digest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
LOCK = ROOT / 'rust/Cargo.lock'
BRIDGE = HERE / 'token_aggregator_oracle.rs'
RELEASE = '1.99.1'
PACKAGE = 'token-aggregator-original'
CRATES = ('pipecat-core', 'pipecat-text')
SUPPORT = ['token_aggregator_cases.py']
SCHEMA = 'pipecat.hia.token-aggregator-original.v1'
FIXTURE_SCHEMA = 'pipecat.hia.token-aggregator-fixture.v1'
ENTRY = 'pipecat_text::{SimpleTextAggregator,SkipTagsAggregator,TextAggregator}::{new,aggregate,text,flush,reset,handle_interruption,set_language,language,aggregation_type}'
SCOPE = 'complete Token-mode lifecycle of SimpleTextAggregator and SkipTagsAggregator; Sentence/Word segmentation excluded'
IDENTITY = 'public return Aggregation values and text/language/type observations after every public operation; private fields never accessed'

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def sources():
    paths = {ROOT / 'rust/Cargo.toml', LOCK}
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
            or receipt['scope'] != SCOPE or receipt['identity_observation'] != IDENTITY
            or receipt['source_transform'] != 'none'
            or receipt['production_dependency'] is not False):
        raise ValueError('original public Token aggregator source identity changed')
    validate_dependencies(receipt['dependencies'])
    if '--locked' not in receipt['command'] or '--offline' not in receipt['command']:
        raise ValueError('original Token aggregator was not compiled with locked offline dependencies')
    return receipt

def bind(path):
    library = C.CDLL(str(path))
    library.oracle_token_aggregator.argtypes = [C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
    library.oracle_token_aggregator.restype = C.c_uint64
    return library

def load(path):
    path = Path(path).resolve(strict=True)
    receipt = validate_receipt(json.loads(path.with_name('token_aggregator_original.build.json').read_text()))
    if receipt['artifact_sha256'] != digest(path):
        raise ValueError('original Token-aggregator binary changed')
    library = bind(path); library.receipt = receipt
    return library

def validate_aggregation(value):
    if not isinstance(value,dict) or set(value)!={'text','type'} or not isinstance(value['text'],str) or value['type'] not in ('sentence','token'):
        raise ValueError('original Aggregation shape changed')
    return value

def validate_state(value):
    if not isinstance(value,dict) or set(value)!={'text','language','aggregation_type'} or not isinstance(value['language'],str) or value['aggregation_type']!='token':
        raise ValueError('original public aggregator observation shape changed')
    validate_aggregation(value['text'])
    return value

def validate_observation(value):
    if not isinstance(value,dict) or set(value)!={'ok','initial','steps','execution'} or value['ok'] is not True:
        raise ValueError('invalid original public Token aggregator witness')
    validate_state(value['initial'])
    if not isinstance(value['steps'],list):raise ValueError('missing original public aggregator steps')
    for step in value['steps']:
        if not isinstance(step,dict) or set(step)!={'result','state'}:raise ValueError('invalid original aggregator step')
        validate_state(step['state'])
    counts=value['execution'];keys={'constructor_calls','aggregate_calls','text_calls','flush_calls',
        'reset_calls','interrupt_calls','set_language_calls','language_calls','aggregation_type_calls'}
    if set(counts)!=keys or any(type(x) is not int or x<0 for x in counts.values()) or counts['constructor_calls']!=1:
        raise ValueError('original public aggregator method counters differ')
    return value

def observe(library,value):
    raw=value if isinstance(value,bytes) else wire(value);source=C.create_string_buffer(raw)
    size=library.oracle_token_aggregator(source,len(raw),None,0)
    if size==(1<<64)-1 or size>32*1024*1024:raise ValueError('invalid test-only oracle input or output size')
    output=C.create_string_buffer(size)
    written=library.oracle_token_aggregator(source,len(raw),output,size)
    if written!=size or bytes(source)[:len(raw)]!=raw:raise ValueError('original result changed across size/write calls')
    return validate_observation(json.loads(bytes(output)))

def execution(rows):
    counts=collections.Counter()
    for row in rows:counts.update(row['result']['execution'])
    return dict(traces=len(rows),original_calls=2*len(rows),input_errors=0,
                original_method_calls={k:2*v for k,v in sorted(counts.items())},
                observations_sha256=hashlib.sha256(json.dumps(rows,sort_keys=True,separators=(',',':')).encode()).hexdigest())

def validate_fixture(value):
    if value['schema']!=FIXTURE_SCHEMA:raise ValueError('unknown original Token aggregator fixture')
    validate_receipt(value['receipt']);inputs=cases();rows=value['observations']
    if value['cases_sha256']!=input_digest(inputs) or len(rows)!=len(inputs):raise ValueError('Token aggregator inputs changed')
    names={name:name+'_calls' for name in ('aggregate','text','flush','reset','interrupt',
        'set_language','language','aggregation_type')}
    for (label,case),row in zip(inputs,rows,strict=True):
        if set(row)!={'label','input_sha256','result'} or row['label']!=label or row['input_sha256']!=hashlib.sha256(wire(case)).hexdigest():
            raise ValueError('Token aggregator input identity changed')
        result=validate_observation(row['result']);counts={v:0 for v in names.values()};counts['constructor_calls']=1
        if len(result['steps'])!=len(case['ops']):raise ValueError('original aggregator dropped an operation')
        for name in ('text','language','aggregation_type'):counts[names[name]]=len(case['ops'])+1
        for op,step in zip(case['ops'],result['steps'],strict=True):
            name=op[0];counts[names[name]]+=1;out=step['result']
            if name=='aggregate':
                if not isinstance(out,list):raise ValueError('aggregate return variant changed')
                for aggregation in out:validate_aggregation(aggregation)
            elif name=='text' or (name=='flush' and out is not None):validate_aggregation(out)
            elif name in ('language','aggregation_type'):
                if not isinstance(out,str):raise ValueError('public string observation changed')
            elif out is not None:raise ValueError('public unit/Option return variant changed')
        if counts!=result['execution']:raise ValueError('original aggregator method-call count changed')
    if value['receipt']['execution']!=execution(rows):raise ValueError('original observation digest changed')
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
    artifact = out / 'libtoken_aggregator_original.so'
    shutil.copyfile(out / 'target/release/libtoken_aggregator_original.so', artifact)
    receipt = dict(schema=SCHEMA, source_snapshot=snapshot, support_sha256=helpers,
                   bridge_sha256=bridgehash, builder_sha256=builderhash,
                   artifact_sha256=digest(artifact), manifest_sha256=digest(out / 'Cargo.toml'),
                   resolved_lock_sha256=resolved_hash, dependencies=deps,
                   resolved_features=metadata['resolve']['nodes'], rust_release=RELEASE,
                   rustc_verbose=version, rustc_sha256=digest(rustc), cargo_sha256=digest(cargo),
                   production_dependency=False, original_entry=ENTRY, scope=SCOPE, identity_observation=IDENTITY,
                   original_complete_crates=list(CRATES), source_transform='none', command=command)
    record = out / 'token_aggregator_original.build.json'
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
