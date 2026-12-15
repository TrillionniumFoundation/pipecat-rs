#!/usr/bin/env python3
"""Fetch only the locked serde_json/zmij oracle closure in an isolated project.

This prepares test dependencies; it neither builds production code nor changes
the repository lockfile. Every selected transitive package becomes an exact
manifest requirement, then fetched identities and archives are checked against
the original lock before the offline oracle builder may run.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tomllib

ROOT = Path(__file__).resolve().parents[2]
LOCK = ROOT / 'rust/Cargo.lock'
ROOTS = {'serde_json': '1.0.151', 'zmij': '1.0.23'}
REGISTRY = 'registry+https://github.com/rust-lang/crates.io-index'
RELEASE = '1.99.1'
PACKAGE = 'pipecat-json-oracle-prefetch'
SCHEMA = 'pipecat.hia.json-oracle-prefetch.v1'


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def dependency(record, packages):
    match = re.fullmatch(r'([A-Za-z0-9_-]+)(?: ([^ ()]+))?(?: \(([^)]+)\))?', record)
    if match is None:
        raise ValueError('unsupported lock dependency: ' + record)
    name, version, source = match.groups()
    candidates = [row for row in packages if row['name'] == name
                  and (version is None or row['version'] == version)
                  and (source is None or row.get('source') == source)]
    if len(candidates) != 1:
        raise ValueError('ambiguous or missing locked dependency: ' + record)
    return candidates[0]


def closure(lock):
    packages = lock['package']
    pending = [dependency(name + ' ' + version, packages)
               for name, version in ROOTS.items()]
    selected = {}
    while pending:
        row = pending.pop()
        identity = (row['name'], row['version'])
        if identity in selected:
            continue
        if row.get('source') != REGISTRY or not re.fullmatch('[0-9a-f]{64}', row.get('checksum', '')):
            raise ValueError('oracle prefetch requires checksummed crates.io packages: ' + str(identity))
        selected[identity] = row
        if len(selected) > 32:
            raise ValueError('unexpectedly large oracle dependency closure')
        pending.extend(dependency(value, packages) for value in row.get('dependencies', []))
    # Exact requirements use ordinary dependency names, so duplicate versions
    # need an explicit review rather than implicit aliases or fresh resolution.
    if len({name for name, _ in selected}) != len(selected):
        raise ValueError('multiple versions of one oracle dependency require review')
    return [selected[key] for key in sorted(selected)]


def manifest(packages):
    lines = ['[package]', 'name=' + json.dumps(PACKAGE), 'version="0.0.0"',
             'edition="2021"', '', '[workspace]', '', '[dependencies]']
    for row in packages:
        lines.append(json.dumps(row['name']) + '=' + json.dumps('=' + row['version']))
    return '\n'.join(lines) + '\n'


def seed_lock(packages, version):
    if version not in (3, 4):
        raise ValueError('unsupported original Cargo.lock format')
    records = [dict(name=PACKAGE, version='0.0.0',
                    dependencies=[row['name'] for row in packages])] + packages
    lines = ['# Isolated oracle prefetch; identities copied from rust/Cargo.lock.',
             'version = ' + str(version), '']
    for row in sorted(records, key=lambda row: (row['name'], row['version'])):
        lines.append('[[package]]')
        for key in ('name', 'version', 'source', 'checksum', 'dependencies'):
            if key in row:
                lines.append(key + ' = ' + json.dumps(row[key], ensure_ascii=True))
        lines.append('')
    return '\n'.join(lines)


def validate_resolved(resolved, expected):
    pins = {(row['name'], row['version']): (row['source'], row['checksum'])
            for row in expected}
    actual = {}
    roots = 0
    for row in resolved['package']:
        if row['name'] == PACKAGE:
            if row['version'] != '0.0.0' or row.get('source') is not None:
                raise ValueError('isolated prefetch root identity changed')
            roots += 1
            continue
        identity = (row['name'], row['version'])
        value = (row.get('source'), row.get('checksum'))
        if identity in actual or pins.get(identity) != value:
            raise ValueError('prefetch resolved an unpinned dependency: ' + str(identity))
        actual[identity] = value
    if roots != 1 or actual != pins:
        raise ValueError('prefetch dependency set differs from original locked closure')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--cargo', required=True, type=Path)
    parser.add_argument('--rustc', required=True, type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    if output.exists():
        parser.error('--output must be a new directory')
    if output.is_relative_to(ROOT):
        parser.error('--output must be outside the repository')
    cargo, rustc = args.cargo.resolve(strict=True), args.rustc.resolve(strict=True)
    original_hash, helper_hash = digest(LOCK), digest(__file__)
    lock = tomllib.loads(LOCK.read_text())
    packages = closure(lock)
    version = subprocess.check_output([str(rustc), '-vV'], text=True)
    if 'release: ' + RELEASE + '\n' not in version or 'host: x86_64-unknown-linux-gnu\n' not in version:
        raise ValueError('expected the pinned Linux x86-64 Rust ' + RELEASE + ' toolchain')
    cargo_version = subprocess.check_output([str(cargo), '-vV'], text=True)
    (output / 'src').mkdir(parents=True)
    (output / 'src/lib.rs').write_text('// Dependency prefetch only; never compiled.\n')
    (output / 'Cargo.toml').write_text(manifest(packages))
    (output / 'Cargo.lock').write_text(seed_lock(packages, lock['version']))
    seeded_hash = digest(output / 'Cargo.lock')
    env = dict(os.environ, RUSTC=str(rustc), CARGO_TARGET_DIR=str(output / 'target'))
    command = [str(cargo), 'fetch', '--manifest-path', str(output / 'Cargo.toml')]
    # Cargo may prune feature-unused edges from the copied seed graph. All
    # package versions are exact direct requirements; the resulting identity
    # set is checked before any compilation. Only this private lock may change.
    result = subprocess.run(command, cwd=output, env=env, capture_output=True,
                            text=True, timeout=300)
    (output / 'cargo-fetch.stdout.log').write_text(result.stdout)
    (output / 'cargo-fetch.stderr.log').write_text(result.stderr)
    if result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    validate_resolved(tomllib.loads((output / 'Cargo.lock').read_text()), packages)
    fetched_hash = digest(output / 'Cargo.lock')
    metadata_command = [str(cargo), 'metadata', '--manifest-path', str(output / 'Cargo.toml'),
                        '--format-version', '1', '--locked', '--offline']
    result = subprocess.run(metadata_command, cwd=output, env=env, capture_output=True,
                            text=True, timeout=60)
    (output / 'cargo-metadata.stderr.log').write_text(result.stderr)
    if result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    metadata = json.loads(result.stdout)
    pins = {(row['name'], row['version']): row for row in packages}
    archives = []
    for row in metadata['packages']:
        if row['name'] == PACKAGE:
            continue
        key = (row['name'], row['version'])
        pin = pins.get(key)
        if pin is None or row.get('source') != pin['source']:
            raise ValueError('metadata contains an unpinned package')
        directory = Path(row['manifest_path']).parent
        archive = (directory.parents[2] / 'cache' / directory.parent.name /
                   (row['name'] + '-' + row['version'] + '.crate'))
        if digest(archive) != pin['checksum']:
            raise ValueError('fetched crate archive differs from original checksum')
        archives.append(dict(name=row['name'], version=row['version'],
                             checksum=pin['checksum']))
    if {(row['name'], row['version']) for row in archives} != set(pins):
        raise ValueError('metadata omitted a pinned dependency')
    if (digest(LOCK) != original_hash or digest(__file__) != helper_hash or
            digest(output / 'Cargo.lock') != fetched_hash):
        raise ValueError('prefetch inputs or locked resolution changed during validation')
    receipt = dict(schema=SCHEMA, status='PASS', production_dependency=False,
                   lock_sha256=original_hash, helper_sha256=helper_hash,
                   manifest_sha256=digest(output / 'Cargo.toml'), seed_lock_sha256=seeded_hash,
                   fetched_lock_sha256=fetched_hash, rust_release=RELEASE,
                   rustc_verbose=version, cargo_verbose=cargo_version,
                   rustc_sha256=digest(rustc), cargo_sha256=digest(cargo),
                   dependencies=archives, command=command, metadata_command=metadata_command)
    (output / 'prefetch.build.json').write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n')
    print(json.dumps(dict(status='PASS', packages=len(archives), receipt=str(output / 'prefetch.build.json'))), flush=True)


if __name__ == '__main__':
    main()
