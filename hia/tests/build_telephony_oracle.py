"""Build unchanged original telephony/RTVI/G711 sources for differential tests."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tomllib


def build(destination, cargo='cargo', rustc=None, *, bridge=None):
    destination=Path(destination).resolve()
    destination.mkdir(parents=True,exist_ok=False)
    (destination/'src').mkdir()
    root=Path(__file__).resolve().parents[2]
    paths={name:root/path for name,path in {
        'telephony':'rust/crates/pipecat-protocol/src/telephony.rs',
        'rtvi':'rust/crates/pipecat-protocol/src/rtvi.rs',
        'protocol':'rust/crates/pipecat-protocol/src/lib.rs',
        'g711':'rust/crates/pipecat-audio/src/g711.rs',
        'pcm':'rust/crates/pipecat-audio/src/pcm.rs',
        'lock':'rust/Cargo.lock',
        'bridge':'hia/tests/telephony_session_oracle.rs',
    }.items()}
    if bridge is not None:
        paths['bridge'] = Path(bridge).resolve()
    inputs={name:path.read_bytes() for name,path in paths.items()}
    protocol=inputs['protocol'].decode()
    dtmf=protocol[protocol.index('#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]'):
                  protocol.index('#[derive(Debug, Error)]')].encode()
    wire=protocol[protocol.index('/// WebSocket text and binary payloads'):protocol.index('/// Gateway traffic')].encode()
    pcm=inputs['pcm'].decode();start=pcm.index('pub fn decode_pcm16_le(');opening=pcm.index('{',start)
    depth=1;end=opening+1
    while depth:
        depth += (pcm[end]=='{')-(pcm[end]=='}');end+=1
    selected={'dtmf.rs':dtmf,'wire.rs':wire,'pcm_decoder.rs':pcm[start:end].encode()+b'\n'}
    files={'original.rs':inputs['telephony'],'rtvi.rs':inputs['rtvi'],'g711.rs':inputs['g711'],
           'lib.rs':inputs['bridge'],**selected}
    for name,data in files.items():(destination/'src'/name).write_bytes(data)
    (destination/'Cargo.lock').write_bytes(inputs['lock'])
    (destination/'Cargo.toml').write_text('''[package]
name = "pipecat-telephony-original-oracle"
version = "0.0.0"
edition = "2021"
[lib]
crate-type = ["cdylib"]
[dependencies]
serde = { version = "=1.0.229", features = ["derive"] }
serde_json = "=1.0.151"
base64 = "=0.22.1"
''')
    env=dict(os.environ,CARGO_TARGET_DIR=str(destination/'target'))
    if rustc:env['RUSTC']=shutil.which(rustc) or str(Path(rustc).resolve())
    command=[str(cargo),'build','--release']
    result=subprocess.run(command,cwd=destination,env=env,text=True,capture_output=True,timeout=600)
    (destination/'build.stdout.log').write_text(result.stdout)
    (destination/'build.stderr.log').write_text(result.stderr)
    if result.returncode:raise RuntimeError('Original telephony build failed: '+str(destination/'build.stderr.log'))
    expected={(p['name'],p['version']):(p.get('source'),p.get('checksum')) for p in tomllib.loads(inputs['lock'].decode())['package']}
    dependencies=[]
    for p in tomllib.loads((destination/'Cargo.lock').read_text())['package']:
        if p['name']=='pipecat-telephony-original-oracle':continue
        if expected.get((p['name'],p['version']))!=(p.get('source'),p.get('checksum')):
            raise RuntimeError('Reference dependency differs from original lock: '+str(p['name']))
        dependencies.append(p)
    for name,path in paths.items():
        if path.read_bytes()!=inputs[name]:raise RuntimeError('Reference input changed: '+name)
    artifact=destination/'target/release/libpipecat_telephony_original_oracle.so'
    receipt=dict(schema='pipecat.hia.telephony-original-oracle.v1',
        inputs={n:hashlib.sha256(v).hexdigest() for n,v in inputs.items()},
        extracted={n:hashlib.sha256(v).hexdigest() for n,v in selected.items()},dependencies=dependencies,
        command=command,library_sha256=hashlib.sha256(artifact.read_bytes()).hexdigest())
    for name,exe in [('rustc',env.get('RUSTC','rustc')),('cargo',str(cargo))]:
        receipt[name]=subprocess.check_output([exe,'--version'],text=True).strip()
    (destination/'oracle-build.json').write_text(json.dumps(receipt,indent=2)+'\n')
    return artifact
