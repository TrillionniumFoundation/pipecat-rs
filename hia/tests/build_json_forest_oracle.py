#!/usr/bin/env python3
"""Build unchanged locked serde_json and retain original JSON-to-Value observations."""
from __future__ import annotations
import argparse,base64,ctypes as C,gzip,hashlib,json,os,shutil,subprocess,tarfile,tomllib
from pathlib import Path
from json_forest_cases import cases,input_digest,MAX
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
LOCK=ROOT/'rust/Cargo.lock'
BRIDGE=HERE/'json_forest_oracle.rs'
CASES=HERE/'json_forest_cases.py'
SCHEMA='pipecat.hia.json-forest-original.v1'
RELEASE='1.99.1'
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def observations_digest(rows):return hashlib.sha256(json.dumps(rows,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def locked():return {(r['name'],r['version']):(r.get('source'),r.get('checksum')) for r in tomllib.loads(LOCK.read_text())['package']}
def bind(path):
 lib=C.CDLL(str(path));lib.oracle_json_forest.argtypes=[C.c_void_p,C.c_uint64]*4+[C.c_uint32];lib.oracle_json_forest.restype=C.c_uint64
 lib.oracle_json_normalize.argtypes=[C.c_void_p,C.c_uint64,C.c_void_p,C.c_uint64];lib.oracle_json_normalize.restype=C.c_uint64
 return lib
def validate_receipt(r):
 if (r['schema']!=SCHEMA or r['lock_sha256']!=digest(LOCK) or r['bridge_sha256']!=digest(BRIDGE) or r['builder_sha256']!=digest(__file__)
  or r['cases_sha256']!=digest(CASES) or r['rust_release']!=RELEASE or r['production_dependency'] is not False):raise ValueError('original JSON forest identity changed')
 pins=locked()
 for d in r['dependencies']:
  if pins.get((d['name'],d['version']))!=(d.get('source'),d.get('checksum')):raise ValueError('original dependency drift')
 if r['serde_json_features']!=['default','std']:raise ValueError('original parser features changed')
 if {d['name'] for d in r['compiled_original_sources']}!={'serde_json','zmij'}:raise ValueError('missing authenticated original source inventory')
def load(path):
 path=Path(path).resolve(strict=True);r=json.loads(path.with_name('json-forest-original.build.json').read_text());validate_receipt(r)
 if r['artifact_sha256']!=digest(path):raise ValueError('original JSON forest artifact changed')
 lib=bind(path);lib.receipt=r;return lib
def validate_fixture(value):
 if value['schema']!='pipecat.hia.json-forest-fixture.v1':raise ValueError('unknown original JSON forest fixture')
 validate_receipt(value['receipt'])
 rows=cases();observations=value['observations']
 if value['cases_sha256']!=input_digest(rows) or len(observations)!=len(rows):raise ValueError('original observation input set changed')
 for (label,raw,exact),observed in zip(rows,observations,strict=True):
  if (observed['label'],observed['source_sha256'],observed['exact_error_class'])!=(label,hashlib.sha256(raw).hexdigest(),exact):raise ValueError('original observation input identity changed')
 valid=sum(row['status']==0 for row in observations);forest_calls=len(rows)+valid;serializations=valid*2
 expected=dict(cases=len(rows),valid_values=valid,observations_sha256=observations_digest(observations),original_forest_calls=forest_calls,original_parse_calls=forest_calls+serializations,original_serialization_calls=serializations)
 if value['receipt']['execution']!=expected:raise ValueError('original observations differ from execution receipt')
 for key in ('original_forest_calls','original_parse_calls','original_serialization_calls'):
  if value[key]!=expected[key]:raise ValueError('original execution call count changed')
 return value
def observe(lib,raw):
 source=C.create_string_buffer(raw);meta=(C.c_uint8*16)();C.memset(meta,0xa5,16)
 status=lib.oracle_json_forest(source,len(raw),None,0,None,0,meta,16,0);calls=1
 if status:
  if bytes(meta)!=b'\xa5'*16:raise ValueError('original failure changed metadata')
  return dict(status=status),calls,0
 import struct
 count,nbytes,pbytes,tokens=struct.unpack('<4I',bytes(meta));nodes=(C.c_uint8*(nbytes+19))();pool=(C.c_uint8*(pbytes+19))()
 C.memset(nodes,0xa5,len(nodes));C.memset(pool,0xa5,len(pool))
 result=lib.oracle_json_forest(source,len(raw),nodes,nbytes,pool,pbytes,meta,16,1);calls+=1
 if result or bytes(nodes)[nbytes:]!=b'\xa5'*19 or bytes(pool)[pbytes:]!=b'\xa5'*19:raise ValueError('original emission changed extent')
 length=lib.oracle_json_normalize(source,len(raw),None,0);normalized=(C.c_uint8*length)()
 if lib.oracle_json_normalize(source,len(raw),normalized,length)!=length:raise ValueError('original serialization size changed')
 enc=lambda b:base64.b64encode(bytes(b)).decode()
 return dict(status=0,metadata=enc(meta),nodes=enc(bytes(nodes)[:nbytes]),strings=enc(bytes(pool)[:pbytes]),normalized=enc(normalized)),calls,2
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',required=True,type=Path);p.add_argument('--cargo',required=True);p.add_argument('--rustc',required=True);p.add_argument('--fixture',required=True,type=Path);a=p.parse_args()
 out=a.output.resolve()
 if out.exists():p.error('--output must be new')
 cargo,rustc=Path(a.cargo).resolve(strict=True),Path(a.rustc).resolve(strict=True);version=subprocess.check_output([str(rustc),'-vV'],text=True)
 if 'release: '+RELEASE+'\n' not in version:raise ValueError('unexpected original compiler')
 inputs=[LOCK,BRIDGE,Path(__file__),CASES,cargo,rustc];snapshot={str(x):digest(x) for x in inputs}
 (out/'src').mkdir(parents=True);shutil.copyfile(BRIDGE,out/'src/lib.rs');shutil.copyfile(LOCK,out/'Cargo.lock')
 (out/'Cargo.toml').write_text('[package]\nname="pipecat-json-forest-oracle"\nversion="0.0.0"\nedition="2021"\n[lib]\ncrate-type=["cdylib"]\n[dependencies]\nserde_json="=1.0.151"\nzmij="=1.0.23"\n[profile.release]\nopt-level=2\npanic="abort"\n')
 env=dict(os.environ,RUSTC=str(rustc),CARGO_TARGET_DIR=str(out/'target'));command=[str(cargo),'build','--release','--offline']
 r=subprocess.run(command,cwd=out,env=env,capture_output=True,text=True,timeout=300)
 (out/'cargo.stdout.log').write_text(r.stdout);(out/'cargo.stderr.log').write_text(r.stderr)
 if r.returncode:raise RuntimeError(r.stderr)
 dependencies=[];pins=locked()
 for d in tomllib.loads((out/'Cargo.lock').read_text())['package']:
  if d['name']=='pipecat-json-forest-oracle':continue
  if pins.get((d['name'],d['version']))!=(d.get('source'),d.get('checksum')):raise ValueError('dependency drift: '+str(d))
  dependencies.append(d)
 metadata=json.loads(subprocess.check_output([str(cargo),'metadata','--format-version','1','--locked','--offline'],cwd=out,env=env,text=True));sources=[];features=None
 for package in metadata['packages']:
  if package['name'] not in ('serde_json','zmij'):continue
  directory=Path(package['manifest_path']).parent;files={};archive=directory.parents[2]/'cache'/directory.parent.name/(package['name']+'-'+package['version']+'.crate');checksum=pins[(package['name'],package['version'])][1]
  if digest(archive)!=checksum:raise ValueError('original archive checksum mismatch')
  with tarfile.open(archive,'r:gz') as tar:
   for source in sorted((directory/'src').rglob('*.rs')):
    relative=source.relative_to(directory).as_posix();identity=digest(source);original=tar.extractfile(package['name']+'-'+package['version']+'/'+relative).read()
    if hashlib.sha256(original).hexdigest()!=identity:raise ValueError('original source differs from authenticated archive')
    files[relative]=identity
  sources.append(dict(name=package['name'],version=package['version'],crate_checksum=checksum,files=files))
  if package['name']=='serde_json':features=sorted(next(n for n in metadata['resolve']['nodes'] if n['id']==package['id'])['features'])
 if {str(x):digest(x) for x in inputs}!=snapshot:raise ValueError('oracle inputs changed during build')
 artifact=out/'libjson_forest_oracle.so';shutil.copyfile(out/'target/release/libpipecat_json_forest_oracle.so',artifact)
 receipt=dict(schema=SCHEMA,lock_sha256=digest(LOCK),bridge_sha256=digest(BRIDGE),builder_sha256=digest(__file__),cases_sha256=digest(CASES),artifact_sha256=digest(artifact),rust_release=RELEASE,rustc_verbose=version,rustc_sha256=digest(rustc),cargo_sha256=digest(cargo),dependencies=dependencies,compiled_original_sources=sources,serde_json_features=features,production_dependency=False,source_transform='None: complete locked upstream crates compiled without modifications',command=command)
 (out/'json-forest-original.build.json').write_text(json.dumps(receipt,indent=2,sort_keys=True)+'\n');lib=load(artifact)
 rows=cases();observations=[];calls=serializations=0
 for label,raw,exact in rows:
  result,n,s=observe(lib,raw);calls+=n;serializations+=s;observations.append(dict(label=label,source_sha256=hashlib.sha256(raw).hexdigest(),exact_error_class=exact,**result))
 if {str(x):digest(x) for x in inputs}!=snapshot or digest(artifact)!=receipt['artifact_sha256']:raise ValueError('oracle inputs or artifact changed during execution')
 receipt['execution']=dict(cases=len(rows),valid_values=sum(row['status']==0 for row in observations),observations_sha256=observations_digest(observations),original_forest_calls=calls,original_parse_calls=calls+serializations,original_serialization_calls=serializations)
 (out/'json-forest-original.build.json').write_text(json.dumps(receipt,indent=2,sort_keys=True)+'\n')
 fixture=dict(schema='pipecat.hia.json-forest-fixture.v1',receipt=receipt,cases_sha256=input_digest(rows),observations=observations,original_forest_calls=calls,original_parse_calls=calls+serializations,original_serialization_calls=serializations)
 validate_fixture(fixture)
 a.fixture.parent.mkdir(parents=True,exist_ok=True);a.fixture.write_bytes(gzip.compress((json.dumps(fixture,sort_keys=True,separators=(',',':'))+'\n').encode(),mtime=0))
 print(json.dumps(dict(status='PASS',**receipt['execution'],artifact=str(artifact),fixture=str(a.fixture),fixture_sha256=digest(a.fixture))),flush=True)
if __name__=='__main__':main()
