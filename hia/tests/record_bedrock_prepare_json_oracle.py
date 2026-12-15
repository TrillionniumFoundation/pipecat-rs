#!/usr/bin/env python3
"""Execute a source-bound original prepare library on unmodified raw JSON."""
from __future__ import annotations
import argparse, gzip, hashlib, json
from pathlib import Path
import bedrock_body_build_oracle as original
from bedrock_prepare_json_cases import cases, input_digest, oracle_input

HERE = Path(__file__).resolve().parent
SCHEMA = 'pipecat.hia.bedrock-prepare-json-original.v1'
SUPPORT = ('bedrock_prepare_json_cases.py', 'bedrock_body_cases.py', 'completion_request_value_cases.py')


def digest(raw): return hashlib.sha256(raw).hexdigest()


def support(): return {name: digest((HERE / name).read_bytes()) for name in SUPPORT}


def execution(rows):
    successes = sum(row['result']['ok'] for row in rows)
    return dict(cases=len(rows), prepared=successes, original_errors=len(rows) - successes,
                original_prepare_calls=2 * len(rows), original_request_conversions=2 * len(rows),
                original_body_serializations=2 * successes,
                observations_sha256=original.observation_digest(rows))


def validate_fixture(value):
    if (value.get('schema') != SCHEMA or value.get('recorder_sha256') != digest(Path(__file__).read_bytes())
            or value.get('support_sha256') != support()):
        raise ValueError('raw Prepare original recorder identity changed')
    original.validate_receipt(value['original_receipt'])
    if value.get('library_sha256') != value['original_receipt']['artifact_sha256']:
        raise ValueError('raw Prepare original binary identity changed')
    inputs = cases(); rows = value['observations']
    if value.get('cases_sha256') != input_digest(inputs) or len(rows) != len(inputs):
        raise ValueError('raw Prepare original input corpus changed')
    for (label, raw, streaming), row in zip(inputs, rows, strict=True):
        if (set(row) != {'label', 'input_sha256', 'streaming', 'oracle_input_sha256', 'result'}
                or row['label'] != label or row['input_sha256'] != digest(raw)
                or row['streaming'] != streaming
                or row['oracle_input_sha256'] != digest(oracle_input(raw, streaming))):
            raise ValueError('raw Prepare original input identity changed')
        original.validate_observation(row['result'])
    if value['execution'] != execution(rows):
        raise ValueError('raw Prepare retained observations differ from execution digest')
    return value


def record(path):
    library = original.load(path)
    author, helpers = digest(Path(__file__).read_bytes()), support()
    rows = []
    for label, raw, streaming in cases():
        source = oracle_input(raw, streaming)
        observed = original.observe(library, source)
        rows.append(dict(label=label, input_sha256=digest(raw), streaming=streaming,
                         oracle_input_sha256=digest(source), result=observed))
    if (author, helpers) != (digest(Path(__file__).read_bytes()), support()):
        raise ValueError('raw Prepare oracle support changed during execution')
    value = dict(schema=SCHEMA, recorder_sha256=author, support_sha256=helpers,
                 original_receipt=library.receipt, library_sha256=original.digest(path),
                 cases_sha256=input_digest(cases()), observations=rows, execution=execution(rows))
    return validate_fixture(value)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--oracle', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists(): parser.error('--output must not already exist')
    value = record(args.oracle)
    raw = gzip.compress((json.dumps(value, sort_keys=True, separators=(',', ':')) + '\n').encode(), mtime=0)
    args.output.parent.mkdir(parents=True, exist_ok=True); args.output.write_bytes(raw)
    validate_fixture(json.loads(gzip.decompress(args.output.read_bytes())))
    print(json.dumps(dict(fixture_sha256=digest(raw), **value['execution']), sort_keys=True), flush=True)


if __name__ == '__main__': main()
