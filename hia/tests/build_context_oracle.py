#!/usr/bin/env python3
"""Build unchanged pipecat-services/core for native Context differential calls."""
from __future__ import annotations
import argparse,ctypes as C,gzip,hashlib,json,os,shutil,subprocess,tomllib
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=Path(os.environ.get('PIPECAT_CONTEXT_SOURCE_ROOT',HERE.parents[1])).resolve()
LOCK=ROOT/'rust/Cargo.lock'
BRIDGE=HERE/'context_oracle.rs'
SCHEMA='pipecat.hia.context-original.v1'
RELEASE='1.99.1'
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def sources():
 paths=[ROOT/'rust/Cargo.toml',LOCK]
 for name in ('pipecat-core','pipecat-services'):
  directory=ROOT/'rust/crates'/name;paths.extend([directory/'Cargo.toml',*sorted(directory.rglob('*.rs'))])
 return [{'path':str(p.relative_to(ROOT)),'sha256':digest(p)} for p in paths]
def locked():return {(p['name'],p['version']):(p.get('source'),p.get('checksum')) for p in tomllib.loads(LOCK.read_text())['package']}
def bind(path):
 lib=C.CDLL(str(path));lib.oracle_context.argtypes=[x for _ in range(4) for x in (C.c_void_p,C.c_uint64)];lib.oracle_context.restype=C.c_uint64;return lib
def validate_receipt(r):
 if (r['schema']!=SCHEMA or r['source_snapshot']!=sources() or r['bridge_sha256']!=digest(BRIDGE) or r['builder_sha256']!=digest(__file__) or r['rust_release']!=RELEASE or r['production_dependency'] is not False):raise ValueError('original Context source identity changed')
 pins=locked()
 for d in r['dependencies']:
  if pins.get((d['name'],d['version']))!=(d.get('source'),d.get('checksum')):raise ValueError('original Context dependency changed')
 return r
def load(path):
 path=Path(path).resolve(strict=True);r=validate_receipt(json.loads(path.with_name('context-original.build.json').read_text()))
 if r['artifact_sha256']!=digest(path):raise ValueError('original Context binary changed')
 lib=bind(path);lib.receipt=r;return lib
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',type=Path,required=True);p.add_argument('--cargo',required=True);p.add_argument('--rustc',required=True);a=p.parse_args();out=a.output.resolve()
 if out.exists():p.error('--output must be new')
 cargo,rustc=Path(a.cargo).resolve(strict=True),Path(a.rustc).resolve(strict=True)
 version=subprocess.check_output([str(rustc),'-vV'],text=True)
 if 'release: '+RELEASE+'\n' not in version:raise ValueError('wrong original Rust version')
 snapshot=sources();bridgehash=digest(BRIDGE);builderhash=digest(__file__)
 (out/'src').mkdir(parents=True);shutil.copyfile(BRIDGE,out/'src/lib.rs');shutil.copyfile(LOCK,out/'Cargo.lock')
 manifest='[package]\nname="context-original"\nversion="0.0.0"\nedition="2021"\n[lib]\ncrate-type=["cdylib"]\n[dependencies]\n'
 for name in ('pipecat-core','pipecat-services'):manifest+=name+'={path='+json.dumps(str(ROOT/'rust/crates'/name))+'}\n'
 manifest+='serde_json="=1.0.151"\n[profile.release]\nopt-level=2\npanic="abort"\n'
 (out/'Cargo.toml').write_text(manifest)
 env=dict(os.environ,RUSTC=str(rustc),CARGO_TARGET_DIR=str(out/'target'))
 command=[str(cargo),'build','--release','--offline'];r=subprocess.run(command,cwd=out,env=env,capture_output=True,text=True,timeout=600)
 (out/'cargo.stdout.log').write_text(r.stdout);(out/'cargo.stderr.log').write_text(r.stderr)
 if r.returncode:raise RuntimeError(r.stderr or r.stdout)
 dependencies=[];pins=locked()
 for d in tomllib.loads((out/'Cargo.lock').read_text())['package']:
  if d['name']=='context-original':continue
  if pins.get((d['name'],d['version']))!=(d.get('source'),d.get('checksum')):raise ValueError('dependency drift: '+str(d))
  dependencies.append(d)
 if snapshot!=sources() or bridgehash!=digest(BRIDGE) or builderhash!=digest(__file__):raise ValueError('source changed during build')
 artifact=out/'libcontext_original.so';shutil.copyfile(out/'target/release/libcontext_original.so',artifact)
 receipt=dict(schema=SCHEMA,source_snapshot=snapshot,bridge_sha256=bridgehash,builder_sha256=builderhash,artifact_sha256=digest(artifact),dependencies=dependencies,rust_release=RELEASE,rustc_verbose=version,rustc_sha256=digest(rustc),cargo_sha256=digest(cargo),production_dependency=False,source_transform='None: complete original pipecat-services/core crates compiled unchanged',command=command)
 (out/'context-original.build.json').write_text(json.dumps(receipt,indent=2,sort_keys=True)+'\n')
 artifact.with_suffix('.so.gz').write_bytes(gzip.compress(artifact.read_bytes(),mtime=0))
 print(json.dumps(dict(status='PASS',artifact=str(artifact),sha256=digest(artifact),gzip_bytes=artifact.with_suffix('.so.gz').stat().st_size)),flush=True)
if __name__=='__main__':main()
