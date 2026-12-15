#!/usr/bin/env python3
"""Build and execute unchanged full-crate Bedrock raw HTTP/1 response handling as test-only evidence."""
from __future__ import annotations
import argparse, collections, ctypes as C, gzip, hashlib, json, os, shutil, subprocess, tomllib
from pathlib import Path
from bedrock_http_cases import cases, wire, input_digest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
LOCK = ROOT / 'rust/Cargo.lock'
BRIDGE = HERE / 'bedrock_http_oracle.rs'
RELEASE = '1.99.1'
PACKAGE = 'bedrock-http-original'
CRATES = ('pipecat-core', 'pipecat-services', 'pipecat-aws-common', 'pipecat-aws-bedrock')
SUPPORT = ['bedrock_http_cases.py']
SCHEMA = 'pipecat.hia.bedrock-http-original.v1'
FIXTURE_SCHEMA = 'pipecat.hia.bedrock-http-fixture.v1'
ENTRY = 'pipecat_aws_bedrock::BedrockClient::converse'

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
            raise ValueError('original Bedrock dependency drift: ' + repr(row))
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
            or receipt['production_dependency'] is not False
            or receipt.get('loopback_only') is not True or receipt.get('original_client_http') is not True
            or receipt.get('virtual_credentials') is not True
            or receipt.get('raw_http_wire') is not True or receipt.get('explicit_wire_eof') is not True):
        raise ValueError('original Bedrock response source identity changed')
    validate_dependencies(receipt['dependencies'])
    if '--locked' not in receipt['command'] or '--offline' not in receipt['command']:
        raise ValueError('original response was not compiled with locked offline dependencies')
    return receipt

def bind(path):
    library = C.CDLL(str(path))
    library.oracle_bedrock_http.argtypes = [C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
    library.oracle_bedrock_http.restype = C.c_uint64
    return library

def load(path):
    path = Path(path).resolve(strict=True)
    receipt = validate_receipt(json.loads(path.with_name('bedrock_http_original.build.json').read_text()))
    if receipt['artifact_sha256'] != digest(path):
        raise ValueError('original Bedrock response binary changed')
    library = bind(path); library.receipt = receipt
    return library

def validate_observation(value):
    if set(value) != {'outcome', 'http_requests', 'request'} or value['http_requests'] not in (0, 1):
        raise ValueError('request did not enter original converse: ' + repr(value))
    outcome = value['outcome']
    if outcome.get('ok') is True:
        if set(outcome) != {'ok', 'text'} or (outcome['text'] is not None and not isinstance(outcome['text'], str)):
            raise ValueError('malformed original converse result')
    elif outcome.get('ok') is False:
        if set(outcome) != {'ok', 'error'} or not isinstance(outcome['error'], str):
            raise ValueError('malformed original converse error')
    else:
        raise ValueError('unknown original converse outcome')
    request = value['request']
    if value['http_requests'] == 0:
        if request is not None or outcome.get('ok') is not False:
            raise ValueError('uncaptured original HTTP response')
    elif (not isinstance(request, dict) or set(request) != {'route', 'body', 'signed'}
          or request['route'] != 'POST /model/us.amazon.nova-lite-v1%3A0/converse HTTP/1.1'
          or request['signed'] is not True or not isinstance(request['body'], str)
          or not isinstance(json.loads(request['body']), dict)):
        raise ValueError('original signed HTTP request was not observed')
    return value

def observe(library, source):
    if not isinstance(source, bytes): source = wire(source)
    data = C.create_string_buffer(source)
    length = library.oracle_bedrock_http(data, len(source), None, 0)
    if not 0 < length <= 64 * 1024 * 1024:
        raise ValueError('unexpected original response transport result: ' + str(length))
    output = C.create_string_buffer(length + 19); C.memset(output, 0xa5, length + 19)
    written = library.oracle_bedrock_http(data, len(source), output, length)
    if written != length or bytes(output)[length:] != b'\xa5' * 19:
        raise ValueError('original response witness extent changed')
    if bytes(data)[:len(source)] != source:
        raise ValueError('original response transport mutated source')
    return validate_observation(json.loads(bytes(output)[:length]))

def observation_digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(',', ':')).encode()).hexdigest()

def execution(rows):
    some = sum(row['result']['outcome']['ok'] is True and row['result']['outcome']['text'] is not None for row in rows)
    none = sum(row['result']['outcome']['ok'] is True and row['result']['outcome']['text'] is None for row in rows)
    errors = collections.Counter(row['result']['outcome']['error'] for row in rows if not row['result']['outcome']['ok'])
    return dict(cases=len(rows), some=some, none=none, original_errors=len(rows) - some - none,
                input_errors=0, original_converse_calls=2 * len(rows),
                loopback_http_requests=2 * sum(row['result']['http_requests'] for row in rows),
                errors=dict(sorted(errors.items())), observations_sha256=observation_digest(rows))

def validate_fixture(value):
    if value['schema'] != FIXTURE_SCHEMA:
        raise ValueError('unknown original Bedrock response fixture')
    validate_receipt(value['receipt'])
    inputs = cases(); observed = value['observations']
    if value['cases_sha256'] != input_digest(inputs) or len(observed) != len(inputs):
        raise ValueError('original Bedrock response input set changed')
    for (label, case), row in zip(inputs, observed, strict=True):
        if (set(row) != {'label', 'input_sha256', 'result'} or row['label'] != label
                or row['input_sha256'] != hashlib.sha256(wire(case)).hexdigest()):
            raise ValueError('original Bedrock response input identity changed')
        validate_observation(row['result'])
    if value['receipt']['execution'] != execution(observed):
        raise ValueError('original response observations differ from execution receipt')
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
    for name in ('pipecat-core', 'pipecat-services', 'pipecat-aws-bedrock'):
        manifest += name + '={path=' + json.dumps(str(ROOT / 'rust/crates' / name)) + '}\n'
    manifest += 'serde_json="=' + versions[0] + '"\nbase64="=0.22.1"\ntokio={version="=1.53.2",features=["rt","net","io-util","time"]}\n[profile.release]\nopt-level=2\npanic="abort"\n'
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
    artifact = out / 'libbedrock_http_original.so'
    shutil.copyfile(out / 'target/release/libbedrock_http_original.so', artifact)
    receipt = dict(schema=SCHEMA, source_snapshot=snapshot, support_sha256=helpers,
                   bridge_sha256=bridgehash, builder_sha256=builderhash,
                   artifact_sha256=digest(artifact), manifest_sha256=digest(out / 'Cargo.toml'),
                   resolved_lock_sha256=resolved_hash, dependencies=deps,
                   resolved_features=metadata['resolve']['nodes'], rust_release=RELEASE,
                   rustc_verbose=version, rustc_sha256=digest(rustc), cargo_sha256=digest(cargo),
                   production_dependency=False, original_entry=ENTRY, loopback_only=True,
                   original_client_http=True, virtual_credentials=True, raw_http_wire=True, explicit_wire_eof=True,
                   original_complete_crates=list(CRATES), source_transform='none', command=command)
    record = out / 'bedrock_http_original.build.json'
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
