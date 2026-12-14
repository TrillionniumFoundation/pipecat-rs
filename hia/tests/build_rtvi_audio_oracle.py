"""Compile the actual original RTVI module without the rest of the Rust workspace."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tomllib


def build(destination, cargo='cargo', rustc=None, *, bridge=None, profile='audio'):
    if not profile or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789-' for c in profile):
        raise ValueError('Invalid original RTVI oracle profile')
    destination = Path(destination).resolve()
    destination.mkdir(parents=True, exist_ok=False)
    (destination / 'src').mkdir()
    root = Path(__file__).resolve().parents[2]
    paths = {'source': root / 'rust/crates/pipecat-protocol/src/rtvi.rs',
             'library': root / 'rust/crates/pipecat-protocol/src/lib.rs',
             'lock': root / 'rust/Cargo.lock',
             'bridge': Path(bridge) if bridge is not None else Path(__file__).with_name('rtvi_audio_oracle.rs')}
    contents = {key: path.read_bytes() for key, path in paths.items()}
    library = contents['library'].decode()
    start = library.index('#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]')
    stop = library.index('\nimpl DtmfDigit', start)
    dtmf = library[start:stop].encode()
    (destination / 'src/dtmf.rs').write_bytes(dtmf)
    (destination / 'src/original.rs').write_bytes(contents['source'])
    (destination / 'src/lib.rs').write_bytes(contents['bridge'])
    (destination / 'Cargo.lock').write_bytes(contents['lock'])
    manifest = '''[package]
name = "pipecat-rtvi-PROFILE-original-oracle"
version = "0.0.0"
edition = "2021"
[lib]
crate-type = ["cdylib"]
[dependencies]
serde = { version = "=1.0.229", features = ["derive"] }
serde_json = "=1.0.151"
base64 = "=0.22.1"
'''
    (destination / 'Cargo.toml').write_text(manifest.replace('PROFILE', profile))
    environment = dict(os.environ, CARGO_TARGET_DIR=str(destination / 'target'))
    if rustc:
        environment['RUSTC'] = shutil.which(rustc) or str(Path(rustc).resolve())
    command = [str(cargo), 'build', '--release']
    result = subprocess.run(command, cwd=destination, env=environment,
                            text=True, capture_output=True, timeout=600)
    (destination / 'build.stdout.log').write_text(result.stdout)
    (destination / 'build.stderr.log').write_text(result.stderr)
    if result.returncode:
        raise RuntimeError('Original RTVI build failed: ' + str(destination / 'build.stderr.log'))
    packages = tomllib.loads(contents['lock'].decode())['package']
    expected = {(p['name'], p['version']): (p.get('source'), p.get('checksum')) for p in packages}
    dependencies = []
    for package in tomllib.loads((destination / 'Cargo.lock').read_text())['package']:
        if package['name'] == f'pipecat-rtvi-{profile}-original-oracle':
            continue
        identity = package['name'], package['version']
        if expected.get(identity) != (package.get('source'), package.get('checksum')):
            raise RuntimeError('Reference dependency differs from original lock: ' + repr(identity))
        dependencies.append(package)
    for key, path in paths.items():
        if path.read_bytes() != contents[key]:
            raise RuntimeError('Reference input changed during build: ' + key)
    artifact = destination / f'target/release/libpipecat_rtvi_{profile.replace("-", "_")}_original_oracle.so'
    receipt = dict(schema=f'pipecat.hia.rtvi-{profile}-original-oracle.v1',
                   inputs={key: hashlib.sha256(value).hexdigest() for key, value in contents.items()},
                   dtmf_sha256=hashlib.sha256(dtmf).hexdigest(), dependencies=dependencies,
                   command=command, library_sha256=hashlib.sha256(artifact.read_bytes()).hexdigest())
    for name, executable in [('rustc', environment.get('RUSTC', 'rustc')), ('cargo', str(cargo))]:
        receipt[name] = subprocess.check_output([executable, '--version'], text=True).strip()
    (destination / 'oracle-build.json').write_text(json.dumps(receipt, indent=2) + '\n')
    return artifact
