#!/usr/bin/env python3
"""Add one privately owned phase bank to the unchanged DTMF resource loop.

The pinned template retains the direct path and all original admission logic.
Only the two emit calls in a separate copy use the existing exact cached
stream emitter. Failed/oversized optional allocation takes the original loop.
"""
from pathlib import Path
import argparse
import hashlib
import json
import re
import sys

HERE = Path(__file__).resolve().parent
TEMPLATE = HERE / 'dtmf_assets.direct.hia.in'
TEMPLATE_SHA256 = 'f2b7eb5e101ad984cf90e8c824b8deec22f88e08cee4c0c01e1cb1af80f080e5'
sys.path.insert(0, str(HERE.parent / 'protocol'))
from generate_json_number_format import F, clear


def cached_loop(source):
    start = source.index('fn _dtmf_assets_resample(')
    end = source.index('\nfn pc_dtmf_asset_load(', start)
    lines = source[start:end].splitlines()
    output = []
    emit_calls = 0
    for line in lines:
        if line.startswith('fn '):
            line = line.replace('_dtmf_assets_resample(', '_dtmf_assets_resample_cached(')
        if line.startswith(('fn ', 'block ')):
            line = re.sub(r'\b(\w*work):mutbuf',
                          lambda m: m[0] + ',' + m[1][:-4] + 'cache:mutbuf', line)
        elif line.lstrip().startswith(('jump ', 'branch ')):
            line = re.sub(r'\b(\w*work)\b', lambda m: m[0] + ',' + m[1][:-4] + 'cache', line)
        elif '"function":"pc_sinc_emit"' in line:
            args = re.search(r'call\(([^)]*)\)', line).group(1).split(',')
            assert len(args) == 5 and args[2].endswith('work')
            args.insert(1, args[2][:-4] + 'cache')
            line = re.sub(r'call\([^)]*\)', 'call(' + ','.join(args) + ')', line)
            line = line.replace('"function":"pc_sinc_emit"', '"function":"_sccs_emit"')
            emit_calls += 1
        output.append(line)
    assert emit_calls == 2
    return '\n'.join(output) + '\n'


def optional_owner():
    types = ['readbuf', 'usize', 'u32', 'mutbuf', 'mutbuf', 'mutbuf']
    f = F('_dtmf_assets_resample_auto', types, 'u32', alloc=True)
    size = f.call('pc_sinc_cached_cache_bytes', [f.c(8000, 'u32'), f.p[2]], 'u32')
    usable = f.both(f.cmp('gt', size, f.c(0, 'u32')),
                    f.cmp('le', size, f.c(1 << 20, 'u32')))
    f.br(usable, 'allocate', f.p + [size], 'direct', f.p)
    args = f.block('allocate', types + ['u32'])
    size = f.cast(args[-1], 'usize'); args = args[:-1]
    owner, ok = f.var(), f.var()
    f.lines.append('  ' + owner + ':buffer,' + ok + ':bool = buffer.try_new(' + size + ')')
    f.br(ok, 'prepare', args + [owner], 'unavailable', args + [owner])
    args = f.block('prepare', types + ['buffer']); owner = args[-1]; args = args[:-1]
    cache = f.op('borrow.mut', [owner], 'mutbuf')
    required = f.call('pc_dtmf_asset_output_bytes', [args[2]], 'u32')
    ready = f.call('_sccs_prepare', [args[3], cache, required], 'bool')
    f.br(ready, 'cached', args + [owner, cache], 'not_ready', args + [owner, cache])
    args = f.block('cached', types + ['buffer', 'mutbuf'])
    owner, cache = args[-2:]; args = args[:-2]
    result = f.call('_dtmf_assets_resample_cached', args + [cache], 'u32')
    f.op('loan.end', [cache]); clear(f, owner); f.ret(result)
    args = f.block('not_ready', types + ['buffer', 'mutbuf'])
    owner, cache = args[-2:]; args = args[:-2]
    f.op('loan.end', [cache]); clear(f, owner); f.j('direct', *args)
    args = f.block('unavailable', types + ['buffer']); owner = args[-1]; args = args[:-1]
    clear(f, owner); f.j('direct', *args)
    args = f.block('direct', types)
    f.ret(f.call('_dtmf_assets_resample', args, 'u32'))
    return f.end()


def render():
    raw = TEMPLATE.read_bytes()
    if hashlib.sha256(raw).hexdigest() != TEMPLATE_SHA256:
        raise ValueError('original DTMF resource template identity changed')
    source = raw.decode()
    common_end = source.index('fn _dtmf_assets_resample(')
    start = source.index('fn pc_dtmf_asset_load(')
    public = source[start:]
    assert public.count('effects(read,write,trap)') == 1
    assert public.count('"function":"_dtmf_assets_resample"') == 1
    public = public.replace('effects(read,write,trap)', 'effects(alloc,read,write,trap)')
    public = public.replace('"function":"_dtmf_assets_resample"',
                            '"function":"_dtmf_assets_resample_auto"')
    header, common = source[:common_end].split('\n', 1)
    core = header.replace('pipecat_dtmf_assets', 'pipecat_dtmf_assets_core') + '\n' + common
    runtime = (header + '\n' + source[common_end:start]
               + cached_loop(source) + optional_owner() + public)
    return core, runtime


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    core, runtime = render()
    abi = dict(schema='pipecat.hia.abi.v1',
               dependencies=['audio/dtmf_assets_core', 'audio/sinc_cached_kernel'],
               borrowed_exports=[dict(name=name, max_extent=1 << 20) for name in
                   ['pc_dtmf_asset_verify', 'pc_dtmf_asset_info', 'pc_dtmf_asset_wav', 'pc_dtmf_asset_load']])
    core_abi = dict(schema='pipecat.hia.abi.v1',
                   dependencies=['audio/wav', 'audio/sinc', 'crypto/sha256'],
                   borrowed_exports=abi['borrowed_exports'][:3])
    cached_abi = dict(schema='pipecat.hia.abi.v1',
                     dependencies=['audio/dtmf_assets_core', 'audio/sinc_cached'],
                     borrowed_exports=[dict(name='pc_dtmf_asset_load_cached', max_extent=1 << 20)])
    outputs = [(HERE / 'dtmf_assets_core.hia', core), (HERE / 'dtmf_assets.hia', runtime),
               (HERE / 'dtmf_assets_core.abi.json', json.dumps(core_abi, indent=2) + '\n'),
               (HERE / 'dtmf_assets.abi.json', json.dumps(abi, indent=2) + '\n'),
               (HERE / 'dtmf_assets_cached.abi.json', json.dumps(cached_abi, indent=2) + '\n')]
    for path, value in outputs:
        if args.check:
            if path.read_text() != value:
                raise SystemExit('generated resource runtime differs: ' + str(path))
        else:
            path.write_text(value)


if __name__ == '__main__':
    main()
