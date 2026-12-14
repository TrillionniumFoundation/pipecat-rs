#!/usr/bin/env python3
"""Build complete locked serde_json/zmij and retain source-bound formatting observations."""
from __future__ import annotations
import argparse,ctypes as C,hashlib,json,os,shutil,subprocess,tarfile,tomllib
from pathlib import Path
from value_json_cases import groups,input_digest,output_update,observations
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
LOCK=ROOT/'rust/Cargo.lock'
BRIDGE=HERE/'value_json_oracle.rs'
RELEASE='1.98.0'
SCHEMA='pipecat.hia.value-json-original.v1'
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def bind(path):
 lib=C.CDLL(str(path));lib.oracle_value_json.argtypes=[C.c_void_p,C.c_uint64,C.c_void_p,C.c_uint64,C.c_uint32,C.c_void_p,C.c_uint64];lib.oracle_value_json.restype=C.c_uint64
 return lib
def locked():return {(r['name'],r['version']):(r.get('source'),r.get('checksum')) for r in tomllib.loads(LOCK.read_text())['package']}
def load(path):
 path=Path(path).resolve(strict=True);r=json.loads(path.with_name('value-json-original.build.json').read_text())
 if (r['schema']!=SCHEMA or r['lock_sha256']!=digest(LOCK) or r['bridge_sha256']!=digest(BRIDGE) or r['builder_sha256']!=digest(__file__) or r['cases_sha256']!=digest(HERE/'value_json_cases.py') or r['forest_builder_sha256']!=digest(HERE/'value_forest_fixture.py') or r['artifact_sha256']!=digest(path) or r['rust_release']!=RELEASE or r['production_dependency'] is not False):raise ValueError('original formatting identity changed')
 pins=locked()
 for d in r['dependencies']:
  if pins.get((d['name'],d['version']))!=(d.get('source'),d.get('checksum')):raise ValueError('original dependency drift')
 lib=bind(path);lib.receipt=r;return lib
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',required=True,type=Path);p.add_argument('--cargo',required=True);p.add_argument('--rustc',required=True);p.add_argument('--fixture',type=Path,default=HERE/'data/value_json_original.json');a=p.parse_args()
 out=a.output.resolve()
 if out.exists():p.error('--output must be new')
 cargo,rustc=Path(a.cargo).resolve(strict=True),Path(a.rustc).resolve(strict=True)
 version=subprocess.check_output([str(rustc),'-vV'],text=True)
 if 'release: '+RELEASE+'\n' not in version:raise ValueError('wrong original compiler')
 snapshot={str(x):digest(x) for x in [LOCK,BRIDGE,Path(__file__),HERE/'value_json_cases.py',HERE/'value_forest_fixture.py',cargo,rustc]}
 (out/'src').mkdir(parents=True);shutil.copyfile(BRIDGE,out/'src/lib.rs');shutil.copyfile(LOCK,out/'Cargo.lock')
 (out/'Cargo.toml').write_text('[package]\nname="pipecat-value-json-oracle"\nversion="0.0.0"\nedition="2021"\n[lib]\ncrate-type=["cdylib"]\n[dependencies]\nserde_json="=1.0.151"\nzmij="=1.0.23"\n[profile.release]\nopt-level=2\npanic="abort"\n')
 env=dict(os.environ,RUSTC=str(rustc),CARGO_TARGET_DIR=str(out/'target'))
 command=[str(cargo),'build','--release','--offline'];r=subprocess.run(command,cwd=out,env=env,capture_output=True,text=True,timeout=300)
 (out/'cargo.stdout.log').write_text(r.stdout);(out/'cargo.stderr.log').write_text(r.stderr)
 if r.returncode:raise RuntimeError(r.stderr)
 dependencies=[];pins=locked()
 for row in tomllib.loads((out/'Cargo.lock').read_text())['package']:
  if row['name']=='pipecat-value-json-oracle':continue
  if pins.get((row['name'],row['version']))!=(row.get('source'),row.get('checksum')):raise ValueError('dependency drift '+str(row))
  dependencies.append(row)
 metadata=json.loads(subprocess.check_output([str(cargo),'metadata','--format-version','1','--locked','--offline'],cwd=out,env=env,text=True))
 sources=[]
 for package in metadata['packages']:
  if package['name'] not in ('serde_json','zmij'):continue
  directory=Path(package['manifest_path']).parent;files={}
  archive=directory.parents[2]/'cache'/directory.parent.name/(package['name']+'-'+package['version']+'.crate')
  checksum=pins[(package['name'],package['version'])][1]
  if digest(archive)!=checksum:raise ValueError('original crate archive checksum mismatch')
  with tarfile.open(archive,'r:gz') as tar:
   for source in sorted((directory/'src').rglob('*.rs')):
    relative=source.relative_to(directory).as_posix();identity=digest(source)
    original=tar.extractfile(package['name']+'-'+package['version']+'/'+relative).read()
    if hashlib.sha256(original).hexdigest()!=identity:raise ValueError('registry source differs from authenticated archive')
    files[relative]=identity
  sources.append(dict(name=package['name'],version=package['version'],crate_checksum=checksum,files=files))
 if {str(x):digest(x) for x in [LOCK,BRIDGE,Path(__file__),HERE/'value_json_cases.py',HERE/'value_forest_fixture.py',cargo,rustc]}!=snapshot:raise ValueError('oracle build inputs changed')
 artifact=out/'libvalue_json_oracle.so';shutil.copyfile(out/'target/release/libpipecat_value_json_oracle.so',artifact)
 receipt=dict(schema=SCHEMA,lock_sha256=digest(LOCK),bridge_sha256=digest(BRIDGE),builder_sha256=digest(__file__),cases_sha256=digest(HERE/'value_json_cases.py'),forest_builder_sha256=digest(HERE/'value_forest_fixture.py'),artifact_sha256=digest(artifact),rust_release=RELEASE,rustc_verbose=version,rustc_sha256=digest(rustc),cargo_sha256=digest(cargo),dependencies=dependencies,compiled_original_sources=sources,production_dependency=False,source_transform='None: full locked upstream crates compiled without modifications',command=command)
 (out/'value-json-original.build.json').write_text(json.dumps(receipt,indent=2,sort_keys=True)+'\n')
 lib=load(artifact);summaries=[];examples=[];total=original_calls=0;limit=1<<20;limit_error=0x80000a05
 for name,rows in groups():
  h=hashlib.sha256();calls=0;limited=0
  for label,nodes,pool,index in observations(rows):
   nbuf=C.create_string_buffer(nodes);sbuf=C.create_string_buffer(pool)
   length=lib.oracle_value_json(nbuf,len(nodes),sbuf,len(pool),index,None,0);original_calls+=1
   if length==(1<<64)-1:raise ValueError('invalid test transport '+label)
   status=limit_error if length>limit else length;data=b''
   if length<=limit:
    out=(C.c_uint8*(length+19))();C.memset(out,0xa5,len(out))
    actual=lib.oracle_value_json(nbuf,len(nodes),sbuf,len(pool),index,out,len(out));original_calls+=1
    if actual!=length:raise ValueError('original changed size')
    data=bytes(out[:length])
    if bytes(out[length:])!=b'\xa5'*19:raise ValueError('original changed tail')
   output_update(h,status,data);calls+=1;limited+=int(length>limit)
   if name=='directed' and len(examples)<80:examples.append(dict(label=label,index=index,status=status,output=data.decode('utf8')))
  summaries.append(dict(name=name,cases=len(rows),calls=calls,limited=limited,input_sha256=input_digest(rows),output_sha256=h.hexdigest()));total+=calls
 fixture=dict(schema='pipecat.hia.value-json-fixture.v1',receipt=receipt,groups=summaries,examples=examples,original_calls=original_calls)
 a.fixture.parent.mkdir(parents=True,exist_ok=True);a.fixture.write_text(json.dumps(fixture,indent=2,sort_keys=True)+'\n')
 print(json.dumps(dict(status='PASS',cases=sum(r['cases'] for r in summaries),calls=total,original_calls=original_calls,fixture=str(a.fixture),artifact=str(artifact),sha256=digest(artifact))),flush=True)

if __name__=='__main__':main()
