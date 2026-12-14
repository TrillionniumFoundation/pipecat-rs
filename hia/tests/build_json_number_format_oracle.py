#!/usr/bin/env python3
"""Build complete locked serde_json/zmij and retain source-bound formatting observations."""
from __future__ import annotations
import argparse,ctypes as C,hashlib,json,os,shutil,subprocess,tarfile,tomllib
from pathlib import Path
from json_number_format_cases import groups,input_digest,output_update
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
LOCK=ROOT/'rust/Cargo.lock'
BRIDGE=HERE/'json_number_format_oracle.rs'
RELEASE='1.98.0'
SCHEMA='pipecat.hia.json-number-format-original.v1'
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def bind(path):
 lib=C.CDLL(str(path));lib.oracle_json_number_format.argtypes=[C.c_uint32,C.c_uint64,C.c_void_p,C.c_uint64];lib.oracle_json_number_format.restype=C.c_uint32
 return lib
def locked():return {(r['name'],r['version']):(r.get('source'),r.get('checksum')) for r in tomllib.loads(LOCK.read_text())['package']}
def load(path):
 path=Path(path).resolve(strict=True);r=json.loads(path.with_name('json-number-format-original.build.json').read_text())
 if (r['schema']!=SCHEMA or r['lock_sha256']!=digest(LOCK) or r['bridge_sha256']!=digest(BRIDGE) or r['builder_sha256']!=digest(__file__) or r['cases_sha256']!=digest(HERE/'json_number_format_cases.py') or r['artifact_sha256']!=digest(path) or r['rust_release']!=RELEASE or r['production_dependency'] is not False):raise ValueError('original formatting identity changed')
 pins=locked()
 for d in r['dependencies']:
  if pins.get((d['name'],d['version']))!=(d.get('source'),d.get('checksum')):raise ValueError('original dependency drift')
 lib=bind(path);lib.receipt=r;return lib
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',required=True,type=Path);p.add_argument('--cargo',required=True);p.add_argument('--rustc',required=True);p.add_argument('--fixture',type=Path,default=HERE/'data/json_number_format_original.json');a=p.parse_args()
 out=a.output.resolve()
 if out.exists():p.error('--output must be new')
 cargo,rustc=Path(a.cargo).resolve(strict=True),Path(a.rustc).resolve(strict=True)
 version=subprocess.check_output([str(rustc),'-vV'],text=True)
 if 'release: '+RELEASE+'\n' not in version:raise ValueError('wrong original compiler')
 snapshot={str(x):digest(x) for x in [LOCK,BRIDGE,Path(__file__),HERE/'json_number_format_cases.py',cargo,rustc]}
 (out/'src').mkdir(parents=True);shutil.copyfile(BRIDGE,out/'src/lib.rs');shutil.copyfile(LOCK,out/'Cargo.lock')
 (out/'Cargo.toml').write_text('[package]\nname="pipecat-json-number-format-oracle"\nversion="0.0.0"\nedition="2021"\n[lib]\ncrate-type=["cdylib"]\n[dependencies]\nserde_json="=1.0.151"\nzmij="=1.0.23"\n[profile.release]\nopt-level=2\npanic="abort"\n')
 env=dict(os.environ,RUSTC=str(rustc),CARGO_TARGET_DIR=str(out/'target'))
 command=[str(cargo),'build','--release','--offline'];r=subprocess.run(command,cwd=out,env=env,capture_output=True,text=True,timeout=300)
 (out/'cargo.stdout.log').write_text(r.stdout);(out/'cargo.stderr.log').write_text(r.stderr)
 if r.returncode:raise RuntimeError(r.stderr)
 dependencies=[];pins=locked()
 for row in tomllib.loads((out/'Cargo.lock').read_text())['package']:
  if row['name']=='pipecat-json-number-format-oracle':continue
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
 if {str(x):digest(x) for x in [LOCK,BRIDGE,Path(__file__),HERE/'json_number_format_cases.py',cargo,rustc]}!=snapshot:raise ValueError('oracle build inputs changed')
 artifact=out/'libjson_number_format_oracle.so';shutil.copyfile(out/'target/release/libpipecat_json_number_format_oracle.so',artifact)
 receipt=dict(schema=SCHEMA,lock_sha256=digest(LOCK),bridge_sha256=digest(BRIDGE),builder_sha256=digest(__file__),cases_sha256=digest(HERE/'json_number_format_cases.py'),artifact_sha256=digest(artifact),rust_release=RELEASE,rustc_verbose=version,rustc_sha256=digest(rustc),cargo_sha256=digest(cargo),dependencies=dependencies,compiled_original_sources=sources,production_dependency=False,source_transform='None: full locked upstream crates compiled without modifications',command=command)
 (out/'json-number-format-original.build.json').write_text(json.dumps(receipt,indent=2,sort_keys=True)+'\n')
 lib=load(artifact);buf=(C.c_uint8*32)();summaries=[];examples=[]
 for name,rows in groups():
  h=hashlib.sha256()
  for index,(tag,bits) in enumerate(rows):
   C.memset(buf,0xa5,32);status=lib.oracle_json_number_format(tag,bits,buf,32);data=bytes(buf)[:status] if status<0x80000000 else b''
   if bytes(buf)[len(data):]!=b'\xa5'*(32-len(data)):raise ValueError('oracle changed tail')
   output_update(h,status,data)
   if name in ('special','directed','bad_tags') or index<8:examples.append(dict(group=name,tag=tag,bits=bits,status=status,output=data.decode('ascii')))
  summaries.append(dict(name=name,cases=len(rows),input_sha256=input_digest(rows),output_sha256=h.hexdigest()))
 fixture=dict(schema='pipecat.hia.json-number-format-fixture.v1',receipt=receipt,groups=summaries,examples=examples)
 a.fixture.parent.mkdir(parents=True,exist_ok=True);a.fixture.write_text(json.dumps(fixture,indent=2,sort_keys=True)+'\n')
 print(json.dumps(dict(status='PASS',cases=sum(r['cases'] for r in summaries),fixture=str(a.fixture),artifact=str(artifact),sha256=digest(artifact))),flush=True)
if __name__=='__main__':main()
