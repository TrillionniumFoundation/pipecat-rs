#!/usr/bin/env python3
"""Execute complete unchanged text/SentenceX crates and export their real lexical/Unicode data."""
from __future__ import annotations
import argparse, ctypes as C, gzip, hashlib, io, json, os, shutil, struct, subprocess, tarfile, tomllib
from pathlib import Path, PurePosixPath
from sentence_boundary_cases import cases, wire, input_digest, upstream, LANGUAGES, CRATE_SHA256

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
LOCK = ROOT / 'rust/Cargo.lock'
BRIDGE = HERE / 'sentence_boundary_oracle.rs'
RELEASE = '1.99.1'
PACKAGE = 'sentence-boundary-original'
CRATES = ('pipecat-core', 'pipecat-text')
REGISTRY = ('regex', 'regex-automata', 'regex-syntax', 'sentencex')
SUPPORT = ['sentence_boundary_cases.py']
SCHEMA = 'pipecat.hia.sentence-boundary-original.v1'
FIXTURE_SCHEMA = 'pipecat.hia.sentence-boundary-fixture.v1'
ENTRIES = ['pipecat_text::string::resolve_sentence_tokenizer_language',
           'pipecat_text::string::match_endofsentence', 'sentencex::segment']

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def object_digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()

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

def version(name):
    versions = [v for n, v in locked() if n == name]
    if len(versions) != 1: raise ValueError('ambiguous original dependency: ' + name)
    return versions[0]

def validate_dependencies(rows):
    pins, names = locked(), set()
    for row in rows:
        key = row['name'], row['version']; names.add(row['name'])
        if key not in pins or pins[key] != (row.get('source'), row.get('checksum')):
            raise ValueError('original complete text dependency drift: ' + repr(row))
    if not (set(CRATES) | set(REGISTRY) | {'serde_json'}).issubset(names):
        raise ValueError('original complete crate graph is missing')
    return rows

def dependencies(path):
    packages = tomllib.loads(Path(path).read_text())['package']
    bridge = [row for row in packages if row['name'] == PACKAGE]
    if len(bridge) != 1 or bridge[0]['version'] != '0.0.0' or bridge[0].get('source'):
        raise ValueError('unexpected test-only bridge identity')
    return validate_dependencies([row for row in packages if row['name'] != PACKAGE])

def archive_members(path, name, release):
    """Read regular package members without trusting archive extraction paths."""
    expected = name + '-' + release
    result, total = {}, 0
    with tarfile.open(path, 'r:gz') as archive:
        for member in archive.getmembers():
            p = PurePosixPath(member.name)
            if p.is_absolute() or '..' in p.parts or not p.parts or p.parts[0] != expected:
                raise ValueError('unsafe original package member')
            if member.isdir(): continue
            relative = PurePosixPath(*p.parts[1:]).as_posix()
            if not member.isfile() or relative in result or relative in ('', '.'):
                raise ValueError('duplicate or non-regular original package member')
            total += member.size
            if member.size > 64 * 1024 * 1024 or total > 128 * 1024 * 1024:
                raise ValueError('unexpected original package expansion')
            stream = archive.extractfile(member)
            if stream is None: raise ValueError('missing original package bytes')
            data = stream.read()
            if len(data) != member.size: raise ValueError('short original package member')
            result[relative] = dict(bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
    if not result or 'Cargo.toml' not in result: raise ValueError('empty original package')
    return result

def registry_sources(metadata, out, *, copy_archives):
    rows = []
    for name in REGISTRY:
        packages = [p for p in metadata['packages'] if p['name'] == name]
        if len(packages) != 1 or packages[0]['version'] != version(name):
            raise ValueError('registry source resolution drift: ' + name)
        package = packages[0]; release = package['version']
        root = Path(package['manifest_path']).parent.resolve(strict=True)
        if root.name != name+'-'+release or root.parent.parent.name != 'src':
            raise ValueError('unexpected registry source root')
        archive = root.parents[2] / 'cache' / root.parent.name / (root.name + '.crate')
        expected = locked()[(name, release)][1]
        if digest(archive) != expected: raise ValueError('original archive checksum mismatch: '+name)
        members = archive_members(archive, name, release)
        actual = {p.relative_to(root).as_posix(): dict(bytes=p.stat().st_size, sha256=digest(p))
                  for p in root.rglob('*') if p.is_file()
                  and p.relative_to(root).as_posix() not in ('.cargo-ok', '.cargo-checksum.json')}
        if any(p.is_symlink() for p in root.rglob('*')) or actual != members:
            raise ValueError('Cargo cache differs from locked archive: '+name)
        if name == 'sentencex':
            if expected != CRATE_SHA256 or len(members) != 120:
                raise ValueError('wrong complete SentenceX source package')
            for path, sha in upstream()['source_members'].items():
                if members[path]['sha256'] != sha: raise ValueError('imported input source changed: '+path)
        dest = out / archive.name
        if copy_archives:
            shutil.copyfile(archive, dest)
        elif digest(dest) != expected:
            raise ValueError('retained source archive changed: '+name)
        rows.append(dict(name=name, version=release, archive=archive.name, archive_sha256=expected,
                         members=members, members_sha256=object_digest(members)))
    return rows

def validate_registry(rows):
    if [row['name'] for row in rows] != list(REGISTRY):
        raise ValueError('incomplete original registry identity')
    for row in rows:
        if (row['version'] != version(row['name'])
                or row['archive'] != row['name']+'-'+row['version']+'.crate'
                or row['archive_sha256'] != locked()[(row['name'],row['version'])][1]
                or row['members_sha256'] != object_digest(row['members'])):
            raise ValueError('original registry identity changed')
        for name, item in row['members'].items():
            p = PurePosixPath(name)
            if p.is_absolute() or '..' in p.parts or type(item['bytes']) is not int or item['bytes'] < 0:
                raise ValueError('malformed original source inventory')
    if rows[-1]['archive_sha256'] != CRATE_SHA256 or len(rows[-1]['members']) != 120:
        raise ValueError('wrong SentenceX source inventory')
    return rows

def validate_receipt(receipt):
    if (receipt['schema'] != SCHEMA or receipt['source_snapshot'] != sources()
            or receipt['bridge_sha256'] != digest(BRIDGE)
            or receipt['builder_sha256'] != digest(__file__)
            or receipt['support_sha256'] != support()
            or receipt['rust_release'] != RELEASE or receipt['original_entries'] != ENTRIES
            or receipt['original_complete_crates'] != list(CRATES)
            or receipt['source_transform'] != 'none' or receipt['production_dependency'] is not False):
        raise ValueError('original sentence-boundary source identity changed')
    validate_dependencies(receipt['dependencies']); validate_registry(receipt['registry_sources'])
    if '--locked' not in receipt['command'] or '--offline' not in receipt['command']:
        raise ValueError('original sentence boundary was not built locked and offline')
    return receipt

def bind(path):
    library = C.CDLL(str(path))
    library.oracle_sentence_boundary.argtypes = [C.c_void_p,C.c_uint64,C.c_void_p,C.c_uint64]
    library.oracle_sentence_boundary.restype = C.c_uint64
    library.oracle_sentence_unicode.argtypes = [C.c_uint32,C.c_uint32,C.c_void_p,C.c_uint64]
    library.oracle_sentence_unicode.restype = C.c_uint64
    return library

def load(path):
    path = Path(path).resolve(strict=True)
    receipt = validate_receipt(json.loads(path.with_name('sentence_boundary_original.build.json').read_text()))
    if receipt['artifact_sha256'] != digest(path): raise ValueError('original sentence library changed')
    for row in receipt['registry_sources']:
        archive = path.with_name(row['archive'])
        if digest(archive) != row['archive_sha256'] or archive_members(archive,row['name'],row['version']) != row['members']:
            raise ValueError('original source-bound registry archive changed')
    for name, sha in receipt.get('data_artifacts', {}).items():
        if Path(name).name != name or digest(path.with_name(name)) != sha:
            raise ValueError('original primitive/table export changed')
    library = bind(path); library.receipt = receipt
    return library

def observe_raw(library, source):
    if not isinstance(source, bytes): source = wire(source)
    data = C.create_string_buffer(source)
    size = library.oracle_sentence_boundary(data,len(source),None,0)
    if not 0 < size <= 64*1024*1024: raise ValueError('unexpected original transport result')
    output = C.create_string_buffer(size+19); C.memset(output,0xa5,size+19)
    written = library.oracle_sentence_boundary(data,len(source),output,size)
    if written != size or bytes(output)[size:] != b'\xa5'*19 or bytes(data)[:len(source)] != source:
        raise ValueError('original transport violated extents or input immutability')
    value = json.loads(bytes(output)[:size])
    if value.get('ok') is not True: raise ValueError('original rejected transport: '+repr(value))
    return value

def validate_observation(value, case=None):
    expected = {'ok','resolved_language','end_chars','end_byte','input_chars','trimmed_bytes','segments'}
    if set(value) != expected or value['ok'] is not True or not isinstance(value['resolved_language'],str):
        raise ValueError('malformed original sentence observation')
    for name in ('end_chars','end_byte','input_chars','trimmed_bytes'):
        if type(value[name]) is not int or value[name] < 0: raise ValueError('bad original offset')
    if value['end_chars'] > value['input_chars']: raise ValueError('original character boundary exceeds input')
    if not isinstance(value['segments'],list): raise ValueError('bad original spans')
    previous = 0
    for span in value['segments']:
        if set(span) != {'start_byte','end_byte','text'} or not isinstance(span['text'],str):
            raise ValueError('bad original segment descriptor')
        a,b = span['start_byte'],span['end_byte']
        if type(a) is not int or type(b) is not int or not previous <= a <= b <= value['trimmed_bytes']:
            raise ValueError('original span range changed')
        if len(span['text'].encode()) != b-a: raise ValueError('original span byte count changed')
        previous = b
    if case is not None:
        text = case['text']; raw = text.encode()
        if (value['input_chars'] != len(text) or value['end_byte'] != len(text[:value['end_chars']].encode())
                or value['trimmed_bytes'] > len(raw)):
            raise ValueError('original witness does not describe its input')
        for span in value['segments']:
            if raw[span['start_byte']:span['end_byte']] != span['text'].encode():
                raise ValueError('original span is not borrowed from its input')
    return value

def observe(library, source):
    case = json.loads(source) if isinstance(source,bytes) else source
    return validate_observation(observe_raw(library,source),case)

def execution(rows):
    return dict(cases=len(rows), nonzero_boundaries=sum(row['result']['end_chars']!=0 for row in rows),
                sentencex_spans=sum(len(row['result']['segments']) for row in rows),
                original_match_calls=2*len(rows), direct_resolve_calls=2*len(rows),
                direct_segment_calls=2*len(rows), internal_calls_not_counted=True,
                input_errors=0, observations_sha256=object_digest(rows))

def validate_fixture(value):
    if value['schema'] != FIXTURE_SCHEMA: raise ValueError('unknown sentence boundary fixture')
    validate_receipt(value['receipt'])
    inputs, observed = cases(), value['observations']
    if value['cases_sha256'] != input_digest(inputs) or len(observed) != len(inputs):
        raise ValueError('original sentence input set changed')
    for (label,case),row in zip(inputs,observed,strict=True):
        if (set(row) != {'label','input_sha256','result'} or row['label'] != label
                or row['input_sha256'] != hashlib.sha256(wire(case)).hexdigest()):
            raise ValueError('original sentence input identity changed')
        validate_observation(row['result'],case)
    if value['receipt']['execution'] != execution(observed):
        raise ValueError('original sentence observations differ from execution receipt')
    return value

def write_gzip(path, value):
    raw = (json.dumps(value, sort_keys=True, separators=(',', ':'))+'\n').encode()
    path.write_bytes(gzip.compress(raw, mtime=0))

def export_unicode(library, identity, path):
    """Compress actual primitive scalar records; never invoke a sentence reference in production."""
    ranges, lowers, uppers = [], [], []
    raw_hash = hashlib.sha256(); total = 0; batches = 0; contextual_differences = 0
    for start in range(0,0x110000,32768):
        count = min(32768,0x110000-start)
        expected_points = [cp for cp in range(start,start+count) if not 0xd800 <= cp <= 0xdfff]
        size = library.oracle_sentence_unicode(start,count,None,0)
        if size != len(expected_points)*40: raise ValueError('wrong original scalar extent')
        output = C.create_string_buffer(size+19); C.memset(output,0xa5,size+19)
        written = library.oracle_sentence_unicode(start,count,output,size)
        if written != size or bytes(output)[size:] != b'\xa5'*19:
            raise ValueError('original scalar transport wrote beyond capacity')
        raw = bytes(output)[:size]; raw_hash.update(raw)
        for cp, row in zip(expected_points, struct.iter_unpack('<10I',raw), strict=True):
            if row[0] != cp or row[1] & ~0xf03ff or not 1 <= row[8] <= 3 or not 1 <= row[9] <= 3:
                raise ValueError('malformed original scalar record')
            flags = row[1]
            cased, ignorable = bool(flags & 128), bool(flags & 256)
            # Preserve the four actual std::str::to_lowercase observations.
            # Rust's effective contextual predicates need not agree with the
            # separately locked regex property tables (U+0295 is one example).
            right = int(cased and not ignorable); through = int(cased or ignorable)
            expected_sigma = (right<<16)|(through<<17)|(right<<18)|(through<<19)
            if row[1] & 0xf0000 != expected_sigma:
                contextual_differences += 1
            observed = flags >> 16
            if observed & 3 != observed >> 2 or observed & 1 and not observed & 2:
                raise ValueError('inconsistent actual Rust contextual predicates at U+%06X'%cp)
            lower, upper = list(row[2:2+row[8]]), list(row[5:5+row[9]])
            if (any(not 0 <= p <= 0x10ffff or 0xd800 <= p <= 0xdfff for p in lower+upper)
                    or any(v != 0xffffffff for v in row[2+row[8]:5]+row[5+row[9]:8])):
                raise ValueError('invalid original case mapping')
            if ranges and ranges[-1][1]+1 == cp and ranges[-1][2] == flags:
                ranges[-1][1] = cp
            else: ranges.append([cp,cp,flags])
            if lower != [cp]: lowers.append([cp,lower])
            if upper != [cp]: uppers.append([cp,upper])
            total += 1
        batches += 1
    if total != 1112064: raise ValueError('incomplete original Unicode scalar domain')
    value = dict(schema='pipecat.hia.sentence-unicode-table.v1', identity=identity,
                 scalar_count=total, record_format='10u32le:cp,flags,lower3,upper3,lower_count,upper_count',
                 record_sha256=raw_hash.hexdigest(), flags=ranges, lowercase=lowers, uppercase=uppers,
                 flag_layout='bits0..9:original scalar properties;bits16..19:four actual Rust contextual probes',
                 execution=dict(transport_measure_calls=batches,transport_write_calls=batches,
                                scalar_property_rows=total, original_case_mapping_calls=2*total,
                                original_has_alnum_calls=total, original_contextual_lower_calls=4*total,
                                contextual_probe_consistency_checks=2*total,
                                regex_contextual_property_differences=contextual_differences),
                 sentence_result_lookup=False, production_dependency=False)
    write_gzip(path,value)
    return dict(sha256=digest(path),scalar_count=total,record_sha256=value['record_sha256'],
                flag_ranges=len(ranges),lowercase_mappings=len(lowers),uppercase_mappings=len(uppers),
                **value['execution'])

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--cargo',type=Path,required=True)
    parser.add_argument('--rustc',type=Path,required=True)
    parser.add_argument('--fixture',type=Path,required=True)
    parser.add_argument('--prefetch',action='store_true')
    args = parser.parse_args(); out = args.output.resolve()
    if out.exists() or out.is_relative_to(ROOT): parser.error('--output must be new and outside the repository')
    if args.fixture.exists(): parser.error('--fixture must be new')
    cargo, rustc = args.cargo.resolve(strict=True), args.rustc.resolve(strict=True)
    verbose = subprocess.check_output([str(rustc),'-vV'],text=True,timeout=30)
    if ('release: '+RELEASE+'\n' not in verbose or 'host: x86_64-unknown-linux-gnu\n' not in verbose
            or 'commit-hash: 58cf8f9c35b355199727627d07ae34a4e2846d67\n' not in verbose):
        raise ValueError('wrong original Linux x86-64 Rust compiler')
    snapshot, helpers = sources(), support()
    bridgehash, builderhash = digest(BRIDGE), digest(__file__)
    (out/'src').mkdir(parents=True)
    shutil.copyfile(BRIDGE,out/'src/lib.rs'); shutil.copyfile(LOCK,out/'Cargo.lock')
    manifest = '[package]\nname="'+PACKAGE+'"\nversion="0.0.0"\nedition="2021"\n[workspace]\n[lib]\ncrate-type=["cdylib"]\n[dependencies]\n'
    for name in CRATES:
        manifest += name+'={path='+json.dumps(str(ROOT/'rust/crates'/name))+'}\n'
    for name in ('serde_json','regex','sentencex'):
        manifest += name+'="='+version(name)+'"\n'
    manifest += '[profile.release]\nopt-level=2\npanic="abort"\n'
    (out/'Cargo.toml').write_text(manifest)
    env = dict(os.environ,RUSTC=str(rustc),CARGO_TARGET_DIR=str(out/'target'))
    def run(command,prefix,timeout):
        result = subprocess.run(command,cwd=out,env=env,capture_output=True,text=True,timeout=timeout)
        (out/(prefix+'.stdout.log')).write_text(result.stdout)
        (out/(prefix+'.stderr.log')).write_text(result.stderr)
        if result.returncode: raise RuntimeError(result.stderr or result.stdout)
        return result.stdout
    if args.prefetch:
        run([str(cargo),'fetch'],'fetch',600)
    else:
        run([str(cargo),'metadata','--offline','--format-version','1'],'resolve',120)
    deps = dependencies(out/'Cargo.lock'); resolved_hash = digest(out/'Cargo.lock')
    metadata = json.loads(run([str(cargo),'metadata','--locked','--offline','--format-version','1'],'metadata-before',120))
    registry = registry_sources(metadata,out,copy_archives=True)
    command = [str(cargo),'build','--release','--locked','--offline']
    run(command,'cargo',900)
    if dependencies(out/'Cargo.lock') != deps or digest(out/'Cargo.lock') != resolved_hash:
        raise ValueError('original dependency lock changed during build')
    if registry_sources(metadata,out,copy_archives=False) != registry:
        raise ValueError('original registry source changed during build')
    if snapshot != sources() or helpers != support() or bridgehash != digest(BRIDGE) or builderhash != digest(__file__):
        raise ValueError('original oracle inputs changed during build')
    artifact = out/'libsentence_boundary_original.so'
    shutil.copyfile(out/'target/release/libsentence_boundary_original.so',artifact)
    receipt = dict(schema=SCHEMA,source_snapshot=snapshot,support_sha256=helpers,
                   bridge_sha256=bridgehash,builder_sha256=builderhash,artifact_sha256=digest(artifact),
                   manifest_sha256=digest(out/'Cargo.toml'),resolved_lock_sha256=resolved_hash,dependencies=deps,
                   resolved_features=metadata['resolve']['nodes'],registry_sources=registry,
                   rust_release=RELEASE,rustc_verbose=verbose,rustc_sha256=digest(rustc),cargo_sha256=digest(cargo),
                   production_dependency=False,original_entries=ENTRIES,original_complete_crates=list(CRATES),
                   source_transform='none',command=command)
    record = out/'sentence_boundary_original.build.json'
    record.write_text(json.dumps(receipt,indent=2,sort_keys=True)+'\n')
    library = load(artifact)
    identity = dict(source_snapshot=snapshot,bridge_sha256=bridgehash,builder_sha256=builderhash,
                    support_sha256=helpers,rustc_sha256=receipt['rustc_sha256'],rustc_verbose=verbose,
                    original_artifact_sha256=receipt['artifact_sha256'],
                    registry_sources_sha256=object_digest(registry),lock_sha256=digest(LOCK))
    lexical = observe_raw(library,dict(op='tables',languages=list(LANGUAGES)))
    if lexical['rust_unicode_version'] != [17,0,0] or [row['code'] for row in lexical['tables']] != list(LANGUAGES):
        raise ValueError('incomplete original language or Unicode tables')
    lexical = dict(schema='pipecat.hia.sentence-lexical-table.v1',identity=identity,**lexical)
    tablepath = out/'sentence_boundary_tables.json.gz'; write_gzip(tablepath,lexical)
    unicodepath = out/'sentence_boundary_unicode.json.gz'
    receipt['unicode_execution'] = export_unicode(library,identity,unicodepath)
    receipt['table_execution'] = dict(original_factory_calls=2*len(LANGUAGES),original_table_exports=2*len(LANGUAGES))
    receipt['data_artifacts'] = {p.name:digest(p) for p in (tablepath,unicodepath)}
    inputs = cases(); observed = []
    for label,case in inputs:
        try: result = observe(library,case)
        except Exception as error: raise ValueError('original case '+label+': '+str(error)) from error
        observed.append(dict(label=label,input_sha256=hashlib.sha256(wire(case)).hexdigest(),result=result))
    if (snapshot != sources() or helpers != support() or bridgehash != digest(BRIDGE)
            or builderhash != digest(__file__) or digest(artifact) != receipt['artifact_sha256']
            or registry_sources(metadata,out,copy_archives=False) != registry):
        raise ValueError('original inputs or artifact changed during execution')
    receipt['execution'] = execution(observed)
    record.write_text(json.dumps(receipt,indent=2,sort_keys=True)+'\n')
    fixture = dict(schema=FIXTURE_SCHEMA,receipt=receipt,cases_sha256=input_digest(inputs),observations=observed)
    validate_fixture(fixture)
    args.fixture.parent.mkdir(parents=True,exist_ok=True); write_gzip(args.fixture,fixture)
    print(json.dumps(dict(status='PASS',artifact=str(artifact),fixture=str(args.fixture),
                         fixture_sha256=digest(args.fixture),unicode=receipt['unicode_execution'],
                         **receipt['execution'])),flush=True)

if __name__ == '__main__': main()
