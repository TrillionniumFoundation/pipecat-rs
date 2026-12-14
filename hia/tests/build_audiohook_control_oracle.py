"""Build exact original AudioHook ControlMessage and parse_position boundaries."""
from pathlib import Path
import argparse, hashlib, json, os, shutil, subprocess, tomllib

def function(text, marker):
    start=text.index(marker);opening=text.index("{",start);end=opening+1;depth=1
    while depth:
        depth+=(text[end]=="{")-(text[end]=="}");end+=1
    return text[start:end]+"\n"

def build(output,cargo,rustc):
    root=Path(__file__).resolve().parents[2];dest=Path(output).resolve()
    dest.mkdir(parents=True,exist_ok=False);(dest/"src").mkdir()
    paths={"genesys":root/"rust/crates/pipecat-protocol/src/genesys.rs",
           "protocol":root/"rust/crates/pipecat-protocol/src/lib.rs",
           "lock":root/"rust/Cargo.lock",
           "bridge":Path(__file__).with_name("audiohook_control_oracle.rs"),
           "builder":Path(__file__).resolve()}
    inputs={n:p.read_bytes() for n,p in paths.items()}
    genesys=inputs["genesys"].decode();protocol=inputs["protocol"].decode()
    start=genesys.index("#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]")
    stop=genesys.index("/// The caller supplies",start)
    selected='pub const PROTOCOL_VERSION: &str = "2";\n'+genesys[start:stop]
    selected+=function(genesys,"pub fn parse_position(")
    selected+=function(protocol,"pub(crate) fn check_size(")
    (dest/"src/original.rs").write_text(selected)
    (dest/"src/lib.rs").write_bytes(inputs["bridge"])
    (dest/"Cargo.lock").write_bytes(inputs["lock"])
    (dest/"Cargo.toml").write_text('''[package]
name = "pipecat-audiohook-control-original-oracle"
version = "0.0.0"
edition = "2021"
[lib]
crate-type = ["cdylib"]
[dependencies]
serde = { version = "=1.0.229", features = ["derive"] }
serde_json = "=1.0.151"
''')
    rustc=shutil.which(rustc) or str(Path(rustc).resolve())
    cargo=shutil.which(cargo) or str(Path(cargo).resolve())
    identity=subprocess.check_output([rustc,"--version","--verbose"],text=True)
    if "release: 1.98.0\n" not in identity:raise RuntimeError("Rust 1.98.0 required")
    env=dict(os.environ,RUSTC=rustc,CARGO_TARGET_DIR=str(dest/"target"))
    command=[cargo,"build","--release"]
    result=subprocess.run(command,cwd=dest,env=env,text=True,capture_output=True,timeout=600)
    (dest/"build.stdout.log").write_text(result.stdout);(dest/"build.stderr.log").write_text(result.stderr)
    if result.returncode:raise RuntimeError(result.stderr)
    expected={(p["name"],p["version"]):(p.get("source"),p.get("checksum"))
              for p in tomllib.loads(inputs["lock"].decode())["package"]}
    deps=[]
    for p in tomllib.loads((dest/"Cargo.lock").read_text())["package"]:
        if p["name"]=="pipecat-audiohook-control-original-oracle":continue
        assert expected.get((p["name"],p["version"]))==(p.get("source"),p.get("checksum")),p
        deps.append(p)
    for n,p in paths.items():assert p.read_bytes()==inputs[n],n
    artifact=dest/"target/release/libpipecat_audiohook_control_original_oracle.so"
    receipt={"schema":"pipecat.audiohook-control.original.v1","inputs":{n:hashlib.sha256(v).hexdigest() for n,v in inputs.items()},
             "selected_sha256":hashlib.sha256(selected.encode()).hexdigest(),
             "rustc":subprocess.check_output([rustc,"--version"],text=True).strip(),
             "rustc_verbose":identity,"rustc_sha256":hashlib.sha256(Path(rustc).read_bytes()).hexdigest(),
             "cargo":subprocess.check_output([cargo,"--version"],text=True).strip(),"dependencies":deps,
             "command":command,"library_sha256":hashlib.sha256(artifact.read_bytes()).hexdigest()}
    (dest/"oracle-build.json").write_text(json.dumps(receipt,indent=2)+"\n")
    return artifact

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--output",required=True)
    p.add_argument("--cargo",required=True);p.add_argument("--rustc",required=True);a=p.parse_args()
    print(build(a.output,a.cargo,a.rustc))
