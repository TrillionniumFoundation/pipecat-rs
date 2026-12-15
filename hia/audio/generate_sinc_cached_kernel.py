#!/usr/bin/env python3
"""Partition unchanged cached-stream functions into a shared native kernel."""
from pathlib import Path
import argparse
import hashlib
import json
import re

HERE = Path(__file__).resolve().parent
TEMPLATE = HERE / 'sinc_cached_stream.unsplit.hia.in'
TEMPLATE_SHA256 = '500ae295c3e08f9edd25d8e5a1ab5ed9c0ccf93368987e5a3bd564d9d52845ad'
CORE = {'_sccs_pcm', '_sccs_accumulate', '_sccs_emit', '_sccs_prepare'}


def render():
    raw = TEMPLATE.read_bytes()
    if hashlib.sha256(raw).hexdigest() != TEMPLATE_SHA256:
        raise ValueError('original cached-stream template identity changed')
    source = raw.decode()
    functions = re.findall(r'^fn (\w+)\([^\n]*\n.*?^end\n', source, re.M | re.S)
    bodies = re.findall(r'^fn \w+\([^\n]*\n.*?^end\n', source, re.M | re.S)
    if len(bodies) != 8 or set(functions) & CORE != CORE:
        raise ValueError('cached-stream partition inventory changed')
    result = {}
    for name, selected in [('sinc_cached_kernel', True), ('sinc_cached_stream', False)]:
        result[name + '.hia'] = ('hia-asm.v1 hepta.hia.program.v8 pipecat_' + name + '\n'
            + ''.join(body for fn, body in zip(functions, bodies) if (fn in CORE) == selected))
    result['sinc_cached_kernel.abi.json'] = json.dumps(dict(
        schema='pipecat.hia.abi.v1', dependencies=['audio/sinc_cached'], borrowed_exports=[]), indent=2) + '\n'
    result['sinc_cached_stream.abi.json'] = json.dumps(dict(
        schema='pipecat.hia.abi.v1', dependencies=['audio/sinc_cached_kernel'],
        borrowed_exports=[dict(name=name, max_extent=1 << 20) for name in
            ['pc_sinc_cached_stream_process', 'pc_sinc_cached_stream_flush']]), indent=2) + '\n'
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    for name, value in render().items():
        path = HERE / name
        if args.check:
            if path.read_text() != value:
                raise SystemExit('cached-stream partition differs: ' + str(path))
        else:
            path.write_text(value)


if __name__ == '__main__':
    main()
