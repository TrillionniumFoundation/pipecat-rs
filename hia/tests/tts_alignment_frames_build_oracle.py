#!/usr/bin/env python3
"""Build and execute unchanged full-crate direct public TtsAlignmentFrames conversion as test-only evidence."""
from __future__ import annotations
import argparse, collections, ctypes as C, gzip, hashlib, json, os, shutil, subprocess, tomllib
from pathlib import Path
from tts_alignment_frames_cases import cases, wire, input_digest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
LOCK = ROOT / 'rust/Cargo.lock'
BRIDGE = HERE / 'tts_alignment_frames_oracle.rs'
RELEASE = '1.99.1'
PACKAGE = 'tts-alignment-frames-original'
CRATES = ('pipecat-core', 'pipecat-text')
SUPPORT = ['tts_alignment_frames_cases.py']
SCHEMA = 'pipecat.hia.tts-alignment-frames-original.v1'
FIXTURE_SCHEMA = 'pipecat.hia.tts-alignment-frames-fixture.v1'
ENTRY = 'pipecat_text::TtsAlignmentFrames::{new,convert}'
SCOPE = 'direct public mapper; all six event variants; opaque identities issued by original public sequencers'
IDENTITY = 'eight real class-specific Frame probes; relative IDs and per-class ordinals include discarded allocations'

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
        raise ValueError('original direct public TtsAlignmentFrames conversion source identity changed')
    validate_dependencies(receipt['dependencies'])
    if '--locked' not in receipt['command'] or '--offline' not in receipt['command']:
        raise ValueError('original frame mapper was not compiled with locked offline dependencies')
    return receipt

def bind(path):
    library = C.CDLL(str(path))
    library.oracle_tts_alignment_frames.argtypes = [C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
    library.oracle_tts_alignment_frames.restype = C.c_uint64
    return library

def load(path):
    path = Path(path).resolve(strict=True)
    receipt = validate_receipt(json.loads(path.with_name('tts_alignment_frames_original.build.json').read_text()))
    if receipt['artifact_sha256'] != digest(path):
        raise ValueError('original direct public TtsAlignmentFrames conversion binary changed')
    library = bind(path); library.receipt = receipt
    return library

def integer(value, name):
    if type(value) is not int or not 0 <= value < 2**64:
        raise ValueError('invalid unsigned original witness field: ' + name)
    return value

def validate_observation(value):
    if not isinstance(value,dict) or type(value.get('ok')) is not bool or 'execution' not in value:
        raise ValueError('incomplete original direct mapper witness: '+repr(value))
    expected={'ok','identities','execution','batches'} if value['ok'] else {'ok','identities','execution','phase','mapper','error'}
    if set(value)!=expected:raise ValueError('original direct mapper fields differ')
    if not value['ok'] and (value['phase']!='new' or value['error']!='Alignment(InvalidLimits)'):
        raise ValueError('unexpected original mapper constructor refusal')
    identity=value['identities']
    if set(identity)!={'contexts','context_equal','segments'}:raise ValueError('missing original opaque identity observation')
    if identity['contexts']!=[{'generation':7,'serial':0},{'generation':7,'serial':1},{'generation':7,'serial':0},{'generation':8,'serial':0}]:
        raise ValueError('original public identity issuance changed')
    if identity['context_equal']!=[[i==j for j in range(4)] for i in range(4)]:
        raise ValueError('distinct original opaque contexts became equal')
    for row in identity['segments']:
        if set(row)!={'generation','serial'}:raise ValueError('incomplete segment observation')
        for k,v in row.items():integer(v,k)
    classes=['AggregatedTextFrame','TTSTextFrame','AggregatedTextProgressFrame','NativeTtsAlignmentDiagnosticFrame']
    batches=value.get('batches',[]);emitted=0;last=0;ordinals={}
    for batch in batches:
        integer(batch['mapper'],'mapper')
        if type(batch.get('ok')) is not bool:raise ValueError('invalid convert status')
        if not batch['ok']:
            if (set(batch)!={'ok','mapper','error'} or batch['error'] not in ('Alignment(UnknownContext)',
                'Alignment(UnknownSegment)','Alignment(LimitExceeded("frame anchors"))')):
                raise ValueError('unexpected original conversion refusal')
            continue
        if set(batch)!={'ok','mapper','frames'} or not isinstance(batch['frames'],list):raise ValueError('partial original frame batch')
        for frame in batch['frames']:
            if set(frame)!={'id','name_class','name_index','kind','payload','pts','pipeline_pts','metadata',
                    'audio_offset_bits','transport_source','transport_destination','broadcast_sibling_id','interruptible'}:
                raise ValueError('incomplete original Frame witness')
            identifier=integer(frame['id'],'frame id');ordinal=integer(frame['name_index'],'name ordinal')
            if identifier<=last:raise ValueError('non-monotonic original frame identity')
            last=identifier;emitted+=1
            cls=frame['name_class'];kind=frame['kind']
            if (cls not in classes or kind not in ('aggregate','word','progress','diagnostic')
                    or cls!=classes[('aggregate','word','progress','diagnostic').index(kind)]):raise ValueError('original class changed')
            if cls in ordinals and ordinal<=ordinals[cls]:raise ValueError('original name counter reused')
            ordinals[cls]=ordinal
            if frame['pipeline_pts'] is not True or frame['interruptible'] is not True:raise ValueError('original timing/default flags changed')
            integer(frame['pts'],'PTS')
            if frame['audio_offset_bits'] is not None:
                integer(frame['audio_offset_bits'],'audio metadata')
                if kind!='word':raise ValueError('audio metadata entered a non-word Frame')
            if not isinstance(frame['metadata'],dict) or not isinstance(frame['payload'],dict):raise ValueError('invalid original payload')
            refs=[]
            if 'segment_id' in frame['metadata']:refs.append(frame['metadata']['segment_id'])
            if kind in ('progress','diagnostic') and frame['payload'].get('segment_id') is not None:refs.append(frame['payload']['segment_id'])
            if any(type(x) is not int or not 0<x<identifier for x in refs):raise ValueError('anchor reference is not an earlier actual Frame')
    count=value['execution']
    fields={'sequencers_new','contexts_open','segments_register','mapper_new','convert_batches','supplied_events','emitted_frames','allocated_frames','name_allocations','frame_probes'}
    if set(count)!=fields:raise ValueError('incomplete original call counters')
    for key,item in count.items():
        if key!='name_allocations':integer(item,key)
    if (count['sequencers_new']!=3 or count['contexts_open']!=4 or count['frame_probes']!=8
            or count['convert_batches']!=len(batches) or count['emitted_frames']!=emitted
            or count['allocated_frames']<max(emitted,last) or count['segments_register']!=len(identity['segments'])):
        raise ValueError('original call counters do not match observations')
    names=count['name_allocations']
    if set(names)!=set(classes):raise ValueError('missing class allocation probe')
    for cls,number in names.items():
        integer(number,'class allocations')
        if cls in ordinals and ordinals[cls]>=number:raise ValueError('class allocation probe lost a frame')
    if sum(names.values())!=count['allocated_frames']:raise ValueError('class probes disagree with ID probes')
    return value

def observe(library, source):
    if not isinstance(source,bytes):source=wire(source)
    data=C.create_string_buffer(source)
    length=library.oracle_tts_alignment_frames(data,len(source),None,0)
    if not 0<length<=64*1024*1024:raise ValueError('unexpected original frame transport size: '+str(length))
    output=C.create_string_buffer(length+19);C.memset(output,0xa5,length+19)
    written=library.oracle_tts_alignment_frames(data,len(source),output,length)
    if written!=length or bytes(output)[length:]!=b'\xa5'*19:raise ValueError('original witness extent changed')
    if bytes(data)[:len(source)]!=source:raise ValueError('original bridge mutated input')
    return validate_observation(json.loads(bytes(output)[:length]))

def observation_digest(rows):
    return hashlib.sha256(json.dumps(rows,sort_keys=True,separators=(',',':')).encode()).hexdigest()

def execution(rows):
    counters=collections.Counter();names=collections.Counter()
    for row in rows:
        count=row['result']['execution'];counters.update({k:v for k,v in count.items() if k!='name_allocations'})
        names.update(count['name_allocations'])
    return dict(cases=len(rows),constructed=sum(row['result']['ok'] for row in rows),
        construction_errors=sum(not row['result']['ok'] for row in rows),input_errors=0,
        operation_errors=sum(not batch['ok'] for row in rows for batch in row['result'].get('batches',[])),
        original_calls={k:2*v for k,v in sorted(counters.items())},
        original_name_allocations={k:2*v for k,v in sorted(names.items())},observations_sha256=observation_digest(rows))

def validate_fixture(value):
    if value['schema']!=FIXTURE_SCHEMA:raise ValueError('unknown original direct-mapper fixture')
    validate_receipt(value['receipt']);inputs=cases();rows=value['observations']
    if value['cases_sha256']!=input_digest(inputs) or len(rows)!=len(inputs):raise ValueError('direct-mapper inputs changed')
    for (label,case),row in zip(inputs,rows,strict=True):
        if (set(row)!={'label','input_sha256','result'} or row['label']!=label
                or row['input_sha256']!=hashlib.sha256(wire(case)).hexdigest()):raise ValueError('direct-mapper input identity changed')
        result=validate_observation(row['result']);counts=result['execution']
        if counts['segments_register']!=8+case['extra_segments']:raise ValueError('public segment issuance count changed')
        if result['ok']:
            if (len(result['batches'])!=len(case['batches']) or counts['mapper_new']!=len(case['mappers'])
                    or counts['supplied_events']!=sum(len(b['events']) for b in case['batches'])
                    or [b['mapper'] for b in result['batches']]!=[b['mapper'] for b in case['batches']]):
                raise ValueError('original converter dropped or reordered a batch')
        elif counts['mapper_new']!=result['mapper']+1 or counts['supplied_events']!=0:
            raise ValueError('original constructor witness changed')
    if value['receipt']['execution']!=execution(rows):raise ValueError('original output digest or call counts changed')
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
    artifact = out / 'libtts_alignment_frames_original.so'
    shutil.copyfile(out / 'target/release/libtts_alignment_frames_original.so', artifact)
    receipt = dict(schema=SCHEMA, source_snapshot=snapshot, support_sha256=helpers,
                   bridge_sha256=bridgehash, builder_sha256=builderhash,
                   artifact_sha256=digest(artifact), manifest_sha256=digest(out / 'Cargo.toml'),
                   resolved_lock_sha256=resolved_hash, dependencies=deps,
                   resolved_features=metadata['resolve']['nodes'], rust_release=RELEASE,
                   rustc_verbose=version, rustc_sha256=digest(rustc), cargo_sha256=digest(cargo),
                   production_dependency=False, original_entry=ENTRY, scope=SCOPE, identity_observation=IDENTITY,
                   original_complete_crates=list(CRATES), source_transform='none', command=command)
    record = out / 'tts_alignment_frames_original.build.json'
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
