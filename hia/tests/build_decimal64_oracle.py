"""Build finite-number controls and unchanged AudioHook parse_position."""
from pathlib import Path
import argparse,hashlib,json,shutil,subprocess

def build(output,rustc):
    root=Path(__file__).resolve().parents[2];dest=Path(output).resolve()
    dest.mkdir(parents=True,exist_ok=False)
    paths={'genesys':root/'rust/crates/pipecat-protocol/src/genesys.rs',
           'lock':root/'rust/Cargo.lock','bridge':Path(__file__).with_name('decimal64_oracle.rs'),
           'builder':Path(__file__).resolve()}
    inputs={n:p.read_bytes() for n,p in paths.items()}
    original=inputs['genesys'].decode();start=original.index('pub fn parse_position(')
    opening=original.index('{',start);depth=1;end=opening+1
    while depth:
        depth+=(original[end]=='{')-(original[end]=='}');end+=1
    expression='format!("PT{:.3}S", self.position_secs)'
    assert original.count(expression)==1
    selected=original[start:end].encode()+b'\n'
    selected+=('pub fn format_position(value: f64) -> String { '+expression.replace('self.position_secs','value')+' }\n').encode()
    (dest/'position.rs').write_bytes(selected);(dest/'lib.rs').write_bytes(inputs['bridge'])
    rustc=shutil.which(rustc) or str(Path(rustc).resolve())
    identity=subprocess.check_output([rustc,'--version','--verbose'],text=True)
    if 'release: 1.98.0\n' not in identity:raise RuntimeError('Rust 1.98.0 is required')
    lib=dest/'libdecimal64_oracle.so'
    command=[rustc,'--edition=2021','--crate-type=cdylib','-O',str(dest/'lib.rs'),'-o',str(lib)]
    result=subprocess.run(command,text=True,capture_output=True,timeout=120)
    (dest/'build.stdout.log').write_text(result.stdout);(dest/'build.stderr.log').write_text(result.stderr)
    if result.returncode:raise RuntimeError(result.stderr)
    for n,p in paths.items():
        if p.read_bytes()!=inputs[n]:raise RuntimeError('Original source changed: '+n)
    receipt={'schema':'pipecat.decimal64.original.v1',
             'inputs':{n:hashlib.sha256(v).hexdigest() for n,v in inputs.items()},
             'selected_position_sha256':hashlib.sha256(selected).hexdigest(),
             'rustc':subprocess.check_output([rustc,'--version'],text=True).strip(),
             'rustc_verbose':identity,'rustc_sha256':hashlib.sha256(Path(rustc).read_bytes()).hexdigest(),
             'selected_format_expression':expression,'command':command,'library_sha256':hashlib.sha256(lib.read_bytes()).hexdigest()}
    (dest/'oracle-build.json').write_text(json.dumps(receipt,indent=2)+'\n')
    return lib

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--output',required=True)
    parser.add_argument('--rustc',required=True);a=parser.parse_args()
    print(build(a.output,a.rustc))

