"""Build the unchanged original Rust markup functions as a separate test oracle."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tomllib


def build(destination, cargo='cargo', rustc=None):
    destination = Path(destination).resolve()
    destination.mkdir(parents=True, exist_ok=False)
    (destination / 'src').mkdir()
    root = Path(__file__).resolve().parents[2]
    source = root / 'rust/crates/pipecat-text/src/markup_utils.rs'
    lock = root / 'rust/Cargo.lock'
    bridge = Path(__file__).with_name('text_markup_oracle.rs')
    contents = {'source': source.read_bytes(), 'lock': lock.read_bytes(), 'bridge': bridge.read_bytes()}
    packages = tomllib.loads(contents['lock'].decode())['package']
    version = next(p['version'] for p in packages if p['name'] == 'regex')
    (destination / 'src/original.rs').write_bytes(contents['source'])
    (destination / 'src/lib.rs').write_bytes(contents['bridge'])
    (destination / 'Cargo.lock').write_bytes(contents['lock'])
    (destination / 'Cargo.toml').write_text(
        '[package]\nname = "pipecat-markup-original-oracle"\nversion = "0.0.0"\nedition = "2021"\n'
        '[lib]\ncrate-type = ["cdylib"]\n[dependencies]\nregex = "=' + version + '"\n')
    environment = dict(os.environ, CARGO_TARGET_DIR=str(destination / 'target'))
    if rustc:
        environment['RUSTC'] = shutil.which(rustc) or str(Path(rustc).resolve())
    command = [str(cargo), 'build', '--release']
    result = subprocess.run(command, cwd=destination, env=environment,
                            text=True, capture_output=True, timeout=600)
    (destination / 'build.stdout.log').write_text(result.stdout)
    (destination / 'build.stderr.log').write_text(result.stderr)
    if result.returncode:
        raise RuntimeError('Original markup build failed: ' + str(destination / 'build.stderr.log'))
    expected = {(p['name'], p['version']): (p.get('source'), p.get('checksum')) for p in packages}
    dependencies = []
    for package in tomllib.loads((destination / 'Cargo.lock').read_text())['package']:
        if package['name'] == 'pipecat-markup-original-oracle':
            continue
        identity = package['name'], package['version']
        if expected.get(identity) != (package.get('source'), package.get('checksum')):
            raise RuntimeError('Reference dependency differs from original lock: ' + repr(identity))
        dependencies.append(package)
    for key, path in [('source', source), ('lock', lock), ('bridge', bridge)]:
        if path.read_bytes() != contents[key]:
            raise RuntimeError('Reference inputs changed during build: ' + key)
    library = destination / 'target/release/libpipecat_markup_original_oracle.so'
    receipt = dict(schema='pipecat.hia.markup-original-oracle.v1',
                   inputs={key: hashlib.sha256(value).hexdigest() for key, value in contents.items()},
                   dependencies=dependencies, command=command,
                   library_sha256=hashlib.sha256(library.read_bytes()).hexdigest())
    for name, executable in [('rustc', environment.get('RUSTC', 'rustc')), ('cargo', str(cargo))]:
        receipt[name] = subprocess.check_output([executable, '--version'], text=True).strip()
    (destination / 'oracle-build.json').write_text(json.dumps(receipt, indent=2) + '\n')
    return library
