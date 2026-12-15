#!/usr/bin/env python3
"""Build and execute unchanged full-crate TtsAlignment complete aggregate and original frame conversion as test-only evidence."""
from __future__ import annotations
import argparse, collections, ctypes as C, gzip, hashlib, json, os, shutil, subprocess, tomllib
from pathlib import Path
from tts_alignment_aggregate_cases import cases, wire, input_digest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
LOCK = ROOT / 'rust/Cargo.lock'
BRIDGE = HERE / 'tts_alignment_aggregate_oracle.rs'
RELEASE = '1.99.1'
PACKAGE = 'tts-alignment-aggregate-original'
CRATES = ('pipecat-core', 'pipecat-text')
SUPPORT = ['tts_alignment_aggregate_cases.py']
SCHEMA = 'pipecat.hia.tts-alignment-aggregate-original.v1'
FIXTURE_SCHEMA = 'pipecat.hia.tts-alignment-aggregate-fixture.v1'
ENTRY = 'pipecat_text::{TtsAlignment::register_prepared(complete=true),TtsAlignmentFrames::convert}'
SCOPE = 'complete-aggregate-only; both reporting modes; terminal cancel on mapper error'
IDENTITY = 'original Frame allocations; relative to real bracketing probe; actual anchor references'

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
        raise ValueError('original TtsAlignment complete aggregate and original frame conversion source identity changed')
    validate_dependencies(receipt['dependencies'])
    if '--locked' not in receipt['command'] or '--offline' not in receipt['command']:
        raise ValueError('original aggregate alignment was not compiled with locked offline dependencies')
    return receipt

def bind(path):
    library = C.CDLL(str(path))
    library.oracle_tts_alignment_aggregate.argtypes = [C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
    library.oracle_tts_alignment_aggregate.restype = C.c_uint64
    return library

def load(path):
    path = Path(path).resolve(strict=True)
    receipt = validate_receipt(json.loads(path.with_name('tts_alignment_aggregate_original.build.json').read_text()))
    if receipt['artifact_sha256'] != digest(path):
        raise ValueError('original TtsAlignment complete aggregate and original frame conversion binary changed')
    library = bind(path); library.receipt = receipt
    return library

def integer(value, name):
    if type(value) is not int or not 0 <= value < 2**64:
        raise ValueError('invalid unsigned original witness field: ' + name)
    return value

def snapshot(value):
    if set(value) != {'context','baseline','last_pts','closed','boundary'}:
        raise ValueError('incomplete original alignment snapshot')
    if set(value['context']) != {'generation','serial'}:
        raise ValueError('incomplete opaque context observation')
    for key, item in value['context'].items(): integer(item,key)
    if value['baseline'] is not None: integer(value['baseline'],'baseline')
    integer(value['last_pts'],'last_pts')
    if type(value['closed']) is not bool: raise ValueError('invalid closed flag')
    bound=value['boundary']
    if bound.get('ok') is True:
        if set(bound) != {'ok','value'}: raise ValueError('invalid boundary value')
        integer(bound['value'],'boundary')
    elif bound != {'ok':False,'error':'TimestampOverflow'}:
        raise ValueError('invalid original boundary failure')

def validate_observation(value):
    if not isinstance(value,dict) or type(value.get('ok')) is not bool or 'execution' not in value:
        raise ValueError('trace did not produce a complete original witness: ' + repr(value))
    steps=value.get('steps',[])
    if value['ok']:
        if set(value) != {'ok','initial','steps','execution'} or not isinstance(steps,list):
            raise ValueError('incomplete original alignment trace')
        snapshot(value['initial'])
    elif (set(value) != {'ok','phase','error','execution'}
          or value['phase'] not in ('alignment_new','mapper_new') or not isinstance(value['error'],str)):
        raise ValueError('invalid original construction failure')
    methods=collections.Counter(); emitted=0; events=0; converted=0
    previous=0; anchors=set(); class_ordinals={}
    for row in steps:
        if type(row.get('ok')) is not bool or not isinstance(row.get('op'),str):
            raise ValueError('malformed original operation result')
        snapshot(row['state'])
        op=row['op']
        if op!='snapshot':methods[op]+=1
        if row['ok']:
            required={'ok','op','events','frames','state'} | ({'value'} if op=='boundary' else set())
            if set(row)!=required:raise ValueError('incomplete successful original operation')
            if op in ('register','skip','word','start','finish','finalize'):converted+=1
        else:
            required={'ok','op','phase','error','state'} | ({'events'} if row.get('phase')=='frames' else set())
            if set(row)!=required or row['phase'] not in ('alignment','frames') or not isinstance(row['error'],str):
                raise ValueError('incomplete original error result')
            if row['phase']=='frames':methods['cancel_after_mapper_error']+=1;converted+=1
        witnessed=row.get('events',[])
        if not isinstance(witnessed,list):raise ValueError('events are not an array')
        for envelope in witnessed:
            if set(envelope)!={'event','pts_ns','outcome','aggregated_by','audio_offset_ns','spaces'}:
                raise ValueError('incomplete original timing envelope')
            integer(envelope['pts_ns'],'event pts')
            if envelope['audio_offset_ns'] is not None:integer(envelope['audio_offset_ns'],'audio offset')
            if (envelope['outcome'] not in ('Pending','Succeeded') or type(envelope['spaces']) is not bool
                    or not isinstance(envelope['aggregated_by'],str)):
                raise ValueError('invalid original timing envelope')
            if envelope['event'].get('kind') not in ('promoted','progress','word','unreported','skipped','unmatched'):
                raise ValueError('unknown original event')
        events+=len(witnessed)
        for frame in row.get('frames',[]):
            if set(frame)!={'id','name_class','name_index','kind','payload','pts','pipeline_pts','metadata',
                'audio_offset_bits','transport_source','transport_destination','broadcast_sibling_id','interruptible'}:
                raise ValueError('incomplete original frame witness')
            identity=integer(frame['id'],'Frame ID')
            if identity<=previous:raise ValueError('non-unique original Frame identity')
            previous=identity;emitted+=1
            ordinal=integer(frame['name_index'],'Frame name index');name=frame['name_class']
            if not isinstance(name,str) or not name:raise ValueError('missing original Frame class name')
            if name in class_ordinals and ordinal<=class_ordinals[name]:raise ValueError('non-unique Frame name')
            if name not in class_ordinals and ordinal!=0:raise ValueError('Frame name offset was not normalized')
            class_ordinals[name]=ordinal
            if frame['pipeline_pts'] is not True or type(frame['interruptible']) is not bool:
                raise ValueError('missing original pipeline timing marker')
            integer(frame['pts'],'Frame pts')
            if frame['audio_offset_bits'] is not None:integer(frame['audio_offset_bits'],'audio offset bits')
            payload=frame['payload'];kind=frame['kind'];metadata=frame['metadata']
            if not isinstance(payload,dict) or not isinstance(metadata,dict):raise ValueError('bad Frame payload')
            if kind=='aggregate' and payload.get('will_be_spoken') is True:anchors.add(identity)
            references=[]
            if kind in ('progress','diagnostic') and payload.get('segment_id') is not None:references.append(payload['segment_id'])
            if 'segment_id' in metadata:references.append(metadata['segment_id'])
            if any(reference not in anchors for reference in references):raise ValueError('original anchor reference is missing')
            if kind not in ('aggregate','word','progress','diagnostic'):raise ValueError('unknown original Frame variant')
    actual=value['execution']
    expected=dict(alignment_new=1,mapper_new=int(value.get('phase')!='alignment_new'),methods=dict(methods),
                  mapper_convert=converted,snapshots=len(steps)+1 if value['ok'] else 0,events=events,
                  emitted_frames=emitted,allocated_frames=actual.get('allocated_frames'),frame_probes=2)
    if actual!=expected:raise ValueError('original call counters do not match complete observations')
    allocated=integer(actual['allocated_frames'],'allocated frames')
    if allocated<emitted or allocated<previous:raise ValueError('original allocation counter lost created frames')
    return value

def observe(library, source):
    if not isinstance(source,bytes):source=wire(source)
    data=C.create_string_buffer(source)
    length=library.oracle_tts_alignment_aggregate(data,len(source),None,0)
    if not 0<length<=64*1024*1024:raise ValueError('unexpected original alignment transport size: '+str(length))
    output=C.create_string_buffer(length+19);C.memset(output,0xa5,length+19)
    written=library.oracle_tts_alignment_aggregate(data,len(source),output,length)
    if written!=length or bytes(output)[length:]!=b'\xa5'*19:raise ValueError('original witness extent changed')
    if bytes(data)[:len(source)]!=source:raise ValueError('original bridge mutated input')
    return validate_observation(json.loads(bytes(output)[:length]))

def observation_digest(rows):
    return hashlib.sha256(json.dumps(rows,sort_keys=True,separators=(',',':')).encode()).hexdigest()

def execution(rows):
    good=[row['result'] for row in rows if row['result']['ok']]
    counters=collections.Counter()
    methods=collections.Counter()
    for row in rows:
        count=row['result']['execution']
        counters.update({key:value for key,value in count.items() if key!='methods'})
        methods.update(count['methods'])
    return dict(cases=len(rows),constructed=len(good),construction_errors=len(rows)-len(good),
                operations=sum(len(row['steps']) for row in good),
                operation_errors=sum(not step['ok'] for row in good for step in row['steps']),
                input_errors=0,original_calls={key:2*value for key,value in sorted(counters.items())},
                original_methods={key:2*value for key,value in sorted(methods.items())},
                observations_sha256=observation_digest(rows))

def validate_fixture(value):
    if value['schema']!=FIXTURE_SCHEMA:raise ValueError('unknown original complete-aggregate fixture')
    validate_receipt(value['receipt']);inputs=cases();observed=value['observations']
    if value['cases_sha256']!=input_digest(inputs) or len(observed)!=len(inputs):raise ValueError('original trace input set changed')
    for (label,case),row in zip(inputs,observed,strict=True):
        if (set(row)!={'label','input_sha256','result'} or row['label']!=label
                or row['input_sha256']!=hashlib.sha256(wire(case)).hexdigest()):
            raise ValueError('original trace input identity changed')
        result=validate_observation(row['result'])
        if result['ok']:
            if len(result['steps'])!=len(case['events']):raise ValueError('original trace dropped an input event')
            if result['initial']['context']!={'generation':case['generation'],'serial':0}:
                raise ValueError('original trace context identity differs from constructor input')
            if [step['op'] for step in result['steps']]!=[step['op'] for step in case['events']]:
                raise ValueError('original trace event order changed')
    if value['receipt']['execution']!=execution(observed):raise ValueError('original observations differ from execution receipt')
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
    artifact = out / 'libtts_alignment_aggregate_original.so'
    shutil.copyfile(out / 'target/release/libtts_alignment_aggregate_original.so', artifact)
    receipt = dict(schema=SCHEMA, source_snapshot=snapshot, support_sha256=helpers,
                   bridge_sha256=bridgehash, builder_sha256=builderhash,
                   artifact_sha256=digest(artifact), manifest_sha256=digest(out / 'Cargo.toml'),
                   resolved_lock_sha256=resolved_hash, dependencies=deps,
                   resolved_features=metadata['resolve']['nodes'], rust_release=RELEASE,
                   rustc_verbose=version, rustc_sha256=digest(rustc), cargo_sha256=digest(cargo),
                   production_dependency=False, original_entry=ENTRY, scope=SCOPE, identity_observation=IDENTITY,
                   original_complete_crates=list(CRATES), source_transform='none', command=command)
    record = out / 'tts_alignment_aggregate_original.build.json'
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
