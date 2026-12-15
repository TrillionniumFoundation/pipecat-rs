#!/usr/bin/env python3
"""Build and execute unchanged full-crate all public AggregatedFrameSequencer methods across multiple instances as test-only evidence."""
from __future__ import annotations
import argparse, collections, ctypes as C, gzip, hashlib, json, os, shutil, subprocess, tomllib
from pathlib import Path
from aggregated_sequencer_cases import cases, wire, input_digest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
LOCK = ROOT / 'rust/Cargo.lock'
BRIDGE = HERE / 'aggregated_sequencer_oracle.rs'
RELEASE = '1.99.1'
PACKAGE = 'aggregated-sequencer-original'
CRATES = ('pipecat-core', 'pipecat-text')
SUPPORT = ['aggregated_sequencer_cases.py']
SCHEMA = 'pipecat.hia.aggregated-sequencer-original.v1'
FIXTURE_SCHEMA = 'pipecat.hia.aggregated-sequencer-fixture.v1'
ENTRY = 'pipecat_text::AggregatedFrameSequencer::{new,generation,pending_slots,pending_text_bytes,live_contexts,open_context,register_spoken,register_skipped,process_word,close_context,interrupt}'
SCOPE = 'complete public multi-context aggregate lifecycle; original methods and getters; no private checkpoint/token API'
IDENTITY = 'opaque ContextId and SegmentId issued by real public sequencers, public accessors and actual equality; instance indices are observation labels'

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
        raise ValueError('original all public AggregatedFrameSequencer methods across multiple instances source identity changed')
    validate_dependencies(receipt['dependencies'])
    if '--locked' not in receipt['command'] or '--offline' not in receipt['command']:
        raise ValueError('original public sequencer was not compiled with locked offline dependencies')
    return receipt

def bind(path):
    library = C.CDLL(str(path))
    library.oracle_aggregated_sequencer.argtypes = [C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
    library.oracle_aggregated_sequencer.restype = C.c_uint64
    return library

def load(path):
    path = Path(path).resolve(strict=True)
    receipt = validate_receipt(json.loads(path.with_name('aggregated_sequencer_original.build.json').read_text()))
    if receipt['artifact_sha256'] != digest(path):
        raise ValueError('original all public AggregatedFrameSequencer methods across multiple instances binary changed')
    library = bind(path); library.receipt = receipt
    return library

def integer(value,name):
    if type(value) is not int or not 0<=value<2**64:raise ValueError('invalid unsigned witness: '+name)
    return value

def identity(value):
    if not isinstance(value,dict) or set(value)!={'owner','generation','serial'}:raise ValueError('missing opaque identity witness')
    for k,v in value.items():integer(v,k)
    return value

def completion(value):
    fields={'generation','word','overflow','source_text','source_span','display_pos','raw_pos','complete','suppress_in_context','evidence'}
    if not isinstance(value,dict) or set(value)!=fields:raise ValueError('incomplete original completion')
    for key in ('generation','display_pos','raw_pos'):integer(value[key],key)
    for key in ('word','overflow','source_text'):
        if value[key] is not None and not isinstance(value[key],str):raise ValueError('invalid optional completion string')
    span=value['source_span']
    if span is not None:
        if not isinstance(span,list) or len(span)!=2:raise ValueError('invalid source span')
        for part in span:integer(part,'span')
    if type(value['complete']) is not bool or type(value['suppress_in_context']) is not bool:raise ValueError('invalid completion flags')
    if value['evidence'] not in ('ProviderReport','Resynchronized','UnreportedRemainder','AlreadyComplete'):raise ValueError('invalid original evidence')

def validate_observation(value):
    if not isinstance(value,dict) or set(value)!={'constructors','initial','operations','final','identities','execution'}:
        raise ValueError('incomplete original sequencer observation: '+repr(value))
    ctors=value['constructors']
    if not isinstance(ctors,list) or not ctors:raise ValueError('missing original constructor observations')
    for row in ctors:
        if type(row.get('ok')) is not bool or set(row)!=({'ok'} if row['ok'] else {'ok','error'}):raise ValueError('incomplete constructor result')
        if not row['ok'] and not isinstance(row['error'],str):raise ValueError('invalid constructor error')
    live=sum(row['ok'] for row in ctors)
    def state(rows):
        if not isinstance(rows,list) or len(rows)!=len(ctors):raise ValueError('incomplete multi-instance snapshot')
        for ctor,row in zip(ctors,rows,strict=True):
            if not ctor['ok']:
                if row is not None:raise ValueError('failed constructor produced state')
                continue
            if not isinstance(row,dict) or set(row)!={'generation','pending_slots','pending_text_bytes','live_contexts'}:
                raise ValueError('missing original public getter')
            for k,v in row.items():integer(v,k)
    state(value['initial']);state(value['final'])
    ids=value['identities']
    if not isinstance(ids,dict) or set(ids)!={'contexts','segments','unique_contexts','unique_segments'}:raise ValueError('incomplete opaque identity equality witnesses')
    contexts=ids['contexts'];segments=ids['segments']
    if not isinstance(contexts,list) or not isinstance(segments,list):raise ValueError('identity witnesses must be lists')
    handles=[];issued_contexts=[]
    for row in contexts:
        if not isinstance(row,dict) or set(row)!={'handle','owner','generation','serial'} or not isinstance(row['handle'],str):raise ValueError('invalid context handle witness')
        handles.append(row['handle']);issued_contexts.append(identity({k:row[k] for k in ('owner','generation','serial')}))
    for row in segments:identity(row)
    if len(set(handles))!=len(handles) or ids['unique_contexts']!=len(contexts) or ids['unique_segments']!=len(segments):
        raise ValueError('original opaque identities collided')
    if len({tuple(x.values()) for x in issued_contexts})!=len(contexts) or len({(x['owner'],x['generation'],x['serial']) for x in segments})!=len(segments):
        raise ValueError('observation normalization merged distinct issued IDs')
    methods=collections.Counter();emitted=0;created_contexts=[];created_segments=[]
    for row in value['operations']:
        if set(row)!={'owner','op','result','state'} or not isinstance(row['op'],str):raise ValueError('incomplete operation observation')
        owner=integer(row['owner'],'owner');op=row['op'];state(row['state']);result=row['result']
        if owner>=len(ctors) or not ctors[owner]['ok']:raise ValueError('call against nonexistent original instance')
        if op not in ('open','spoken','skipped','word','close','interrupt','snapshot'):raise ValueError('unknown original public method')
        if op!='snapshot':methods[op]+=1
        if not isinstance(result,dict) or type(result.get('ok')) is not bool:raise ValueError('invalid operation status')
        if not result['ok']:
            if set(result)!={'ok','error'} or not isinstance(result['error'],str):raise ValueError('incomplete original error')
            continue
        expected={'ok'}
        if op in ('open','spoken','skipped'):expected.add('id')
        if op in ('skipped','word','close'):expected.add('events')
        if op=='interrupt':expected.add('value');integer(result['value'],'generation')
        if set(result)!=expected:raise ValueError('incomplete successful operation result')
        if 'id' in result:
            identifier=identity(result['id'])
            if identifier['owner']!=owner:raise ValueError('returned identity belongs to another original instance')
            (created_contexts if op=='open' else created_segments).append(identifier)
        for event in result.get('events',[]):
            kind=event.get('kind');common={'kind','context','pts'};identity(event['context'])
            if event['context'] not in issued_contexts:raise ValueError('event context was not issued by original')
            if kind in ('word','unreported'):
                if set(event)!=common|{'segment','completion','append','spaces'}:raise ValueError('incomplete completion event')
                completion(event['completion'])
                if type(event['append']) is not bool or type(event['spaces']) is not bool:raise ValueError('invalid event policy flags')
                integer(event['pts'],'pts')
            elif kind=='skipped':
                if set(event)!=common|{'segment','text','raw_text','destination'}:raise ValueError('incomplete skipped event')
                if not isinstance(event['text'],str) or not isinstance(event['raw_text'],str):raise ValueError('invalid skipped strings')
                if event['destination'] is not None and not isinstance(event['destination'],str):raise ValueError('invalid optional destination')
                if event['pts'] is not None:integer(event['pts'],'optional pts')
            elif kind=='unmatched':
                if set(event)!=common|{'word'} or not isinstance(event['word'],str):raise ValueError('incomplete unmatched event')
                integer(event['pts'],'pts')
            else:raise ValueError('unknown original event variant')
            if 'segment' in event:
                identity(event['segment'])
                if event['segment'] not in segments:raise ValueError('event segment was not issued by original')
            emitted+=1
    if created_contexts!=issued_contexts or created_segments!=segments:raise ValueError('issued identity inventory differs from actual return values')
    snapshot_count=live*(len(value['operations'])+2)
    expected=dict(new=len(ctors),methods=dict(methods),snapshots=snapshot_count,getter_calls=snapshot_count*4,
                  emitted_events=emitted,contexts_issued=len(contexts),segments_issued=len(segments))
    if value['execution']!=expected:raise ValueError('actual original call counters disagree with observations')
    return value

def observe(library,source):
    if not isinstance(source,bytes):source=wire(source)
    data=C.create_string_buffer(source)
    length=library.oracle_aggregated_sequencer(data,len(source),None,0)
    if not 0<length<=64*1024*1024:raise ValueError('unexpected original transport size: '+str(length))
    output=C.create_string_buffer(length+19);C.memset(output,0xa5,length+19)
    written=library.oracle_aggregated_sequencer(data,len(source),output,length)
    if written!=length or bytes(output)[length:]!=b'\xa5'*19:raise ValueError('original output extent changed')
    if bytes(data)[:len(source)]!=source:raise ValueError('original mutated transport input')
    return validate_observation(json.loads(bytes(output)[:length]))

def observation_digest(rows):return hashlib.sha256(json.dumps(rows,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def execution(rows):
    counters=collections.Counter();methods=collections.Counter()
    for row in rows:
        count=row['result']['execution'];counters.update({k:v for k,v in count.items() if k!='methods'});methods.update(count['methods'])
    constructors=[c for row in rows for c in row['result']['constructors']]
    steps=[s for row in rows for s in row['result']['operations']]
    return dict(cases=len(rows),constructors=len(constructors),constructed=sum(c['ok'] for c in constructors),
        construction_errors=sum(not c['ok'] for c in constructors),operations=len(steps),
        operation_errors=sum(not s['result']['ok'] for s in steps),input_errors=0,
        original_calls={k:2*v for k,v in sorted(counters.items())},original_methods={k:2*v for k,v in sorted(methods.items())},
        observations_sha256=observation_digest(rows))

def validate_fixture(value):
    if value['schema']!=FIXTURE_SCHEMA:raise ValueError('unknown original multi-context sequencer fixture')
    validate_receipt(value['receipt']);inputs=cases();rows=value['observations']
    if value['cases_sha256']!=input_digest(inputs) or len(rows)!=len(inputs):raise ValueError('original input set changed')
    for (label,case),row in zip(inputs,rows,strict=True):
        if set(row)!={'label','input_sha256','result'} or row['label']!=label or row['input_sha256']!=hashlib.sha256(wire(case)).hexdigest():
            raise ValueError('original case identity changed')
        result=validate_observation(row['result'])
        if len(result['constructors'])!=len(case['instances']) or len(result['operations'])!=len(case['operations']):raise ValueError('original omitted inputs')
        for spec,initial in zip(case['instances'],result['initial'],strict=True):
            if initial is not None and initial['generation']!=spec['generation']:raise ValueError('constructor generation changed')
        for command,observed in zip(case['operations'],result['operations'],strict=True):
            if command['op']!=observed['op'] or command['owner']!=observed['owner']:raise ValueError('original operation order changed')
    if value['receipt']['execution']!=execution(rows):raise ValueError('original observations differ from execution receipt')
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
    artifact = out / 'libaggregated_sequencer_original.so'
    shutil.copyfile(out / 'target/release/libaggregated_sequencer_original.so', artifact)
    receipt = dict(schema=SCHEMA, source_snapshot=snapshot, support_sha256=helpers,
                   bridge_sha256=bridgehash, builder_sha256=builderhash,
                   artifact_sha256=digest(artifact), manifest_sha256=digest(out / 'Cargo.toml'),
                   resolved_lock_sha256=resolved_hash, dependencies=deps,
                   resolved_features=metadata['resolve']['nodes'], rust_release=RELEASE,
                   rustc_verbose=version, rustc_sha256=digest(rustc), cargo_sha256=digest(cargo),
                   production_dependency=False, original_entry=ENTRY, scope=SCOPE, identity_observation=IDENTITY,
                   original_complete_crates=list(CRATES), source_transform='none', command=command)
    record = out / 'aggregated_sequencer_original.build.json'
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
