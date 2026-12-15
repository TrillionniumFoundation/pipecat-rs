#!/usr/bin/env python3
"""Emit the typed BedrockSettings::resolve policy in HIA Core v8.

The Python generator spells out instructions; the emitted module is native.
All Value operations use the validated immutable forest ABI.
"""
from pathlib import Path
import argparse
import json
from generate_bedrock_request import F

HERE = Path(__file__).resolve().parent
MAX, NONE, INPUT, OUTPUT = 1 << 20, 0xffffffff, 128, 64
BAD_DESCRIPTOR, BAD_FOREST, SMALL = 0x80000b01, 0x80000b02, 0x80000b03
MODEL_NULL, MODEL, MAX_TOKENS, SAMPLING, UNSUPPORTED, STOP_TYPE, STOP_VALUE, LATENCY, EFFORT, CACHE, ADDITIONAL, UNKNOWN = range(0x80000b10, 0x80000b1c)
KEYS = ['stop_sequences', 'latency', 'effort', 'enable_prompt_caching', 'additional_model_request_fields']
PATTERNS = KEYS + ['standard', 'optimized', 'low', 'medium', 'high', 'xhigh', 'max', 'claude',
                  'claude-2', 'claude-instant', 'claude-3', 'claude-opus-4-0',
                  'claude-opus-4-1', 'claude-sonnet-4-0', 'claude-sonnet-4-5', 'claude-haiku-4-5']


def z(f, v): return f.c(v, 'usize')
def u(f, v): return f.c(v, 'u64')
def n(f, buf): return f.op('buffer.len', [buf], 'usize')
def at(f, index, offset): return f.add(f.mul(f.cast(index, 'usize'), z(f, 48), 'usize'), z(f, offset), 'usize')
def get(f, buf, offset, width=4): return f.call('_vf_load', [buf, z(f, offset), z(f, width)], 'u64')
def g(f, buf, offset): return f.cast(get(f, buf, offset), 'u32')
def row(f, nodes, index, offset, width=4): return f.call('_vf_load', [nodes, at(f, index, offset), z(f, width)], 'u64')
def r32(f, nodes, index, offset): return f.cast(row(f, nodes, index, offset), 'u32')
def put(f, out, offset, value, width=4): f.call('_bs_store', [out, z(f, offset), f.cast(value, 'u64'), z(f, width)])
def literal_name(text): return '_bs_eq_' + text.replace('-', '_')
def equal(f, pool, offset, length, text): return f.call(literal_name(text), [pool, offset, length], 'bool')
def node_equal(f, nodes, pool, index, text, key=False):
    base = 24 if key else 16
    return equal(f, pool, f.cast(row(f, nodes, index, base), 'usize'), f.cast(row(f, nodes, index, base + 4), 'usize'), text)
def selected(f, fields, state, fallback, value, width=4):
    return f.sel(f.eq(g(f, fields, state), f.c(2)), get(f, fields, value, width), get(f, fields, fallback, width), 'u64')
def present(f, fields, state, fallback):
    st = g(f, fields, state)
    return f.OR(f.eq(st, f.c(2)), f.AND(f.eq(st, f.c(0)), f.eq(g(f, fields, fallback), f.c(1))))
def sample_good(f, bits):
    mag = f.op('bit.and', [bits, u(f, 0x7fffffffffffffff)], 'u64')
    return f.AND(f.cmp('le', mag, u(f, 0x3ff0000000000000)),
                 f.OR(f.cmp('lt', bits, u(f, 1 << 63)), f.eq(mag, u(f, 0))))


def render():
    parts = ['hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_settings\n']
    f = F('_bs_store', ['mutbuf', 'usize', 'u64', 'usize'], '')
    out, offset, value, width = f.p
    f.j('loop', out, offset, value, width, z(f, 0))
    out, offset, value, width, i = f.block('loop', ['mutbuf', 'usize', 'u64', 'usize', 'usize'])
    f.br(f.cmp('lt', i, width), 'byte', [out, offset, value, width, i], 'done', [])
    out, offset, value, width, i = f.block('byte', ['mutbuf', 'usize', 'u64', 'usize', 'usize'])
    shift = f.cast(f.mul(i, z(f, 8), 'usize'), 'u64')
    b = f.cast(f.op('int.shr.checked', [value, shift], 'u64'), 'u8')
    f.op('buffer.store', [out, f.add(offset, i, 'usize'), b])
    f.j('loop', out, offset, value, width, f.add(i, z(f, 1), 'usize'))
    f.block('done'); f.ret(); parts.append(f.end())

    f = F('_bs_output_flags', ['mutbuf'], 'u32'); out, = f.p
    value = f.c(0)
    for i in range(4):
        b = f.cast(f.op('buffer.load', [out, z(f, 4 + i)], 'u8'), 'u32')
        b = f.op('int.shl.checked', [b, f.c(8 * i)], 'u32')
        value = f.op('bit.or', [value, b], 'u32')
    f.ret(value); parts.append(f.end())

    for text in PATTERNS:
        f = F(literal_name(text), ['readbuf', 'usize', 'usize'], 'bool'); pool, offset, length = f.p
        f.br(f.eq(length, z(f, len(text))), 'bytes', f.p, 'no', [])
        pool, offset, length = f.block('bytes', ['readbuf', 'usize', 'usize'])
        terms = []
        for i, byte in enumerate(text.encode()):
            actual = f.op('buffer.load', [pool, f.add(offset, z(f, i), 'usize')], 'u8')
            terms.append(f.eq(actual, f.c(byte, 'u8')))
        f.ret(f.AND(*terms)); f.block('no'); f.ret(f.c(False, 'bool')); parts.append(f.end())

    for text in PATTERNS[12:]:
        name = '_bs_contains_' + text.replace('-', '_')
        f = F(name, ['readbuf', 'usize', 'usize'], 'bool'); pool, offset, length = f.p
        f.br(f.cmp('ge', length, z(f, len(text))), 'loop', [pool, offset, f.sub(length, z(f, len(text)), 'usize'), z(f, 0)], 'no', [])
        ts = ['readbuf', 'usize', 'usize', 'usize']
        pool, offset, limit, i = f.block('loop', ts)
        matched = equal(f, pool, f.add(offset, i, 'usize'), z(f, len(text)), text)
        f.br(matched, 'yes', [], 'next', [pool, offset, limit, i])
        pool, offset, limit, i = f.block('next', ts)
        f.br(f.cmp('lt', i, limit), 'loop', [pool, offset, limit, f.add(i, z(f, 1), 'usize')], 'no', [])
        f.block('yes'); f.ret(f.c(True, 'bool')); f.block('no'); f.ret(f.c(False, 'bool')); parts.append(f.end())

    f = F('_bs_trailing', ['readbuf', 'usize', 'usize'], 'bool')
    found = f.call('_bs_contains_claude', f.p, 'bool')
    for text in PATTERNS[13:]:
        excluded = f.call('_bs_contains_' + text.replace('-', '_'), f.p, 'bool')
        found = f.AND(found, f.op('bool.not', [excluded], 'bool'))
    f.ret(found); parts.append(f.end())

    f = F('_bs_model', ['readbuf', 'usize', 'usize'], 'bool'); pool, offset, length = f.p
    f.br(f.AND(f.cmp('gt', length, z(f, 0)), f.cmp('le', length, z(f, 2048))), 'loop', [pool, offset, length, z(f, 0), f.c(0), f.c(True, 'bool')], 'bad', [])
    ts = ['readbuf', 'usize', 'usize', 'usize', 'u32', 'bool']
    pool, offset, length, i, seg, dots = f.block('loop', ts)
    f.br(f.cmp('lt', i, length), 'byte', [pool, offset, length, i, seg, dots], 'last', [seg, dots])
    pool, offset, length, i, seg, dots = f.block('byte', ts)
    b = f.op('buffer.load', [pool, f.add(offset, i, 'usize')], 'u8')
    allowed = f.OR(*(f.AND(f.cmp('ge', b, f.c(lo, 'u8')), f.cmp('le', b, f.c(hi, 'u8'))) for lo, hi in [(48, 57), (65, 90), (97, 122)]),
                   *(f.eq(b, f.c(c, 'u8')) for c in [45, 46, 95, 58, 47]))
    f.br(allowed, 'accepted', [pool, offset, length, i, seg, dots, b], 'bad', [])
    pool, offset, length, i, seg, dots, b = f.block('accepted', ts + ['u8'])
    f.br(f.eq(b, f.c(47, 'u8')), 'separator', [pool, offset, length, i, seg, dots], 'part', [pool, offset, length, i, seg, dots, b])
    pool, offset, length, i, seg, dots = f.block('separator', ts)
    bad = f.AND(dots, f.OR(f.eq(seg, f.c(1)), f.eq(seg, f.c(2))))
    f.br(bad, 'bad', [], 'loop', [pool, offset, length, f.add(i, z(f, 1), 'usize'), f.c(0), f.c(True, 'bool')])
    pool, offset, length, i, seg, dots, b = f.block('part', ts + ['u8'])
    f.j('loop', pool, offset, length, f.add(i, z(f, 1), 'usize'), f.add(seg, f.c(1)), f.AND(dots, f.eq(b, f.c(46, 'u8'))))
    seg, dots = f.block('last', ['u32', 'bool'])
    f.ret(f.op('bool.not', [f.AND(dots, f.OR(f.eq(seg, f.c(1)), f.eq(seg, f.c(2))))], 'bool'))
    f.block('bad'); f.ret(f.c(False, 'bool')); parts.append(f.end())

    f = F('_bs_extra_root', ['readbuf', 'u32'], 'bool'); nodes, index = f.p
    f.br(f.eq(index, f.c(NONE)), 'yes', [], 'range', [nodes, index])
    nodes, index = f.block('range', ['readbuf', 'u32'])
    count = f.op('int.div.checked', [n(f, nodes), z(f, 48)], 'usize')
    f.br(f.cmp('lt', f.cast(index, 'usize'), count), 'tag', [nodes, index], 'no', [])
    nodes, index = f.block('tag', ['readbuf', 'u32']); f.ret(f.eq(r32(f, nodes, index, 0), f.c(7)))
    f.block('yes'); f.ret(f.c(True, 'bool')); f.block('no'); f.ret(f.c(False, 'bool')); parts.append(f.end())

    f = F('_bs_shape', ['readbuf', 'readbuf', 'readbuf'], 'u32'); fields, nodes, pool = f.p
    f.br(f.eq(n(f, fields), z(f, INPUT)), 'header', f.p, 'bad', [])
    fields, nodes, pool = f.block('header', ['readbuf', 'readbuf', 'readbuf'])
    terms = [f.eq(g(f, fields, 0), f.c(1)), *(f.eq(g(f, fields, x), f.c(0)) for x in [60, 100, 124]),
             f.cmp('le', g(f, fields, 120), f.c(63))]
    terms += [f.cmp('le', g(f, fields, x), f.c(2)) for x in [4, 36, 52, 76, 96]]
    terms += [f.cmp('le', g(f, fields, x), f.c(1)) for x in [24, 48, 72]]
    for flag, active, offset, length in [(None, None, 8, 12), (4, 2, 16, 20), (24, 1, 28, 32), (36, 2, 40, 44)]:
        off, size = f.cast(get(f, fields, offset), 'usize'), f.cast(get(f, fields, length), 'usize')
        valid = f.eq(f.call('_vf_span', [pool, off, size], 'u32'), f.c(0))
        if flag is not None:
            valid = f.AND(valid, f.OR(f.eq(g(f, fields, flag), f.c(active)), f.AND(f.eq(off, z(f, 0)), f.eq(size, z(f, 0)))))
        terms.append(valid)
    for flag, active, offset, width in [(48, 1, 56, 4), (52, 2, 64, 8), (72, 1, 80, 8), (76, 2, 88, 8), (96, 2, 104, 8)]:
        terms.append(f.OR(f.eq(g(f, fields, flag), f.c(active)), f.eq(get(f, fields, offset, width), u(f, 0))))
    f.br(f.AND(*terms), 'forest', [fields, nodes, pool], 'bad', [])
    fields, nodes, pool = f.block('forest', ['readbuf', 'readbuf', 'readbuf'])
    status = f.call('pc_value_forest_validate', [nodes, pool], 'u32')
    f.br(f.eq(status, f.c(0)), 'extras', [fields, nodes], 'forestbad', [])
    fields, nodes = f.block('extras', ['readbuf', 'readbuf'])
    good = f.AND(*(f.call('_bs_extra_root', [nodes, g(f, fields, x)], 'bool') for x in [112, 116]))
    f.ret(f.sel(good, f.c(0), f.c(BAD_DESCRIPTOR)))
    f.block('bad'); f.ret(f.c(BAD_DESCRIPTOR)); f.block('forestbad'); f.ret(f.c(BAD_FOREST)); parts.append(f.end())

    f = F('_bs_stop', ['readbuf', 'u32'], 'u32'); nodes, index = f.p
    f.br(f.eq(r32(f, nodes, index, 0), f.c(6)), 'count', [nodes, index], 'type', [])
    nodes, index = f.block('count', ['readbuf', 'u32'])
    f.br(f.cmp('le', r32(f, nodes, index, 12), f.c(8192)), 'loop', [nodes, f.add(index, f.c(1)), r32(f, nodes, index, 8)], 'bad', [])
    nodes, index, end = f.block('loop', ['readbuf', 'u32', 'u32'])
    f.br(f.cmp('lt', index, end), 'item', [nodes, index, end], 'done', [])
    nodes, index, end = f.block('item', ['readbuf', 'u32', 'u32'])
    length = r32(f, nodes, index, 20)
    good = f.AND(f.eq(r32(f, nodes, index, 0), f.c(5)), f.cmp('gt', length, f.c(0)), f.cmp('le', length, f.c(1024)))
    f.br(good, 'loop', [nodes, r32(f, nodes, index, 8), end], 'bad', [])
    f.block('done'); f.ret(f.c(0)); f.block('type'); f.ret(f.c(STOP_TYPE)); f.block('bad'); f.ret(f.c(STOP_VALUE)); parts.append(f.end())

    f = F('_bs_extra_admit', ['readbuf', 'readbuf', 'u32'], 'u32'); nodes, pool, index = f.p
    f.br(f.eq(r32(f, nodes, index, 0), f.c(0)), 'done', [], 'key0', f.p)
    for ki, key in enumerate(KEYS):
        nodes, pool, index = f.block('key' + str(ki), ['readbuf', 'readbuf', 'u32'])
        f.br(node_equal(f, nodes, pool, index, key, True), 'value' + str(ki), [nodes, pool, index],
             'key' + str(ki + 1) if ki + 1 < len(KEYS) else 'unknown', [nodes, pool, index] if ki + 1 < len(KEYS) else [])
        nodes, pool, index = f.block('value' + str(ki), ['readbuf', 'readbuf', 'u32'])
        tag = r32(f, nodes, index, 0)
        if key == 'stop_sequences': f.ret(f.call('_bs_stop', [nodes, index], 'u32'))
        elif key in ['latency', 'effort']:
            values = ['standard', 'optimized'] if key == 'latency' else ['low', 'medium', 'high', 'xhigh', 'max']
            good = f.AND(f.eq(tag, f.c(5)), f.OR(*(node_equal(f, nodes, pool, index, text) for text in values)))
            f.ret(f.sel(good, f.c(0), f.c(LATENCY if key == 'latency' else EFFORT)))
        else:
            f.ret(f.sel(f.eq(tag, f.c(1 if key == 'enable_prompt_caching' else 7)), f.c(0), f.c(CACHE if key == 'enable_prompt_caching' else ADDITIONAL)))
    f.block('done'); f.ret(f.c(0)); f.block('unknown'); f.ret(f.c(UNKNOWN)); parts.append(f.end())
    f = F('_bs_first', ['readbuf', 'u32'], 'u32'); nodes, index = f.p
    f.br(f.eq(index, f.c(NONE)), 'empty', [], 'count', f.p)
    nodes, index = f.block('count', ['readbuf', 'u32'])
    f.ret(f.sel(f.eq(r32(f, nodes, index, 12), f.c(0)), f.c(NONE), f.add(index, f.c(1))))
    f.block('empty'); f.ret(f.c(NONE)); parts.append(f.end())
    f = F('_bs_next', ['readbuf', 'u32', 'u32'], 'u32'); nodes, index, parent = f.p
    end = r32(f, nodes, index, 8)
    f.ret(f.sel(f.eq(end, r32(f, nodes, parent, 8)), f.c(NONE), end)); parts.append(f.end())

    f = F('_bs_extras_admit', ['readbuf', 'readbuf', 'u32', 'u32'], 'u32'); nodes, pool, a, b = f.p
    f.j('loop', nodes, pool, a, b, f.call('_bs_first', [nodes, a], 'u32'), f.call('_bs_first', [nodes, b], 'u32'))
    ts = ['readbuf', 'readbuf', 'u32', 'u32', 'u32', 'u32']
    nodes, pool, a, b, ai, bi = f.block('loop', ts)
    f.br(f.eq(ai, f.c(NONE)), 'noa', [nodes, pool, a, b, ai, bi], 'hasa', [nodes, pool, a, b, ai, bi])
    nodes, pool, a, b, ai, bi = f.block('noa', ts)
    f.br(f.eq(bi, f.c(NONE)), 'done', [], 'chooseb', [nodes, pool, a, b, ai, bi])
    nodes, pool, a, b, ai, bi = f.block('hasa', ts)
    f.br(f.eq(bi, f.c(NONE)), 'choosea', [nodes, pool, a, b, ai, bi], 'compare', [nodes, pool, a, b, ai, bi])
    nodes, pool, a, b, ai, bi = f.block('compare', ts)
    cmp = f.call('_vf_compare', [pool, *(f.cast(row(f, nodes, x, off), 'usize') for x in [ai, bi] for off in [24, 28])], 'u32')
    f.br(f.eq(cmp, f.c(1)), 'choosea', [nodes, pool, a, b, ai, bi], 'overlay', [nodes, pool, a, b, ai, bi, cmp])
    nodes, pool, a, b, ai, bi, cmp = f.block('overlay', ts + ['u32'])
    f.br(f.eq(cmp, f.c(0)), 'chooseb', [nodes, pool, a, b, f.call('_bs_next', [nodes, ai, a], 'u32'), bi], 'chooseb', [nodes, pool, a, b, ai, bi])
    for letter in ['a', 'b']:
        nodes, pool, a, b, ai, bi = f.block('choose' + letter, ts)
        chosen = ai if letter == 'a' else bi
        status = f.call('_bs_extra_admit', [nodes, pool, chosen], 'u32')
        nexta = f.call('_bs_next', [nodes, ai, a], 'u32') if letter == 'a' else ai
        nextb = f.call('_bs_next', [nodes, bi, b], 'u32') if letter == 'b' else bi
        f.br(f.eq(status, f.c(0)), 'loop', [nodes, pool, a, b, nexta, nextb], 'error', [status])
    f.block('done'); f.ret(f.c(0)); status, = f.block('error', ['u32']); f.ret(status); parts.append(f.end())

    f = F('_bs_admit', ['readbuf', 'readbuf', 'readbuf'], 'u32'); fields, nodes, pool = f.p
    status = f.call('_bs_shape', f.p, 'u32')
    f.br(f.eq(status, f.c(0)), 'modelstate', f.p, 'error', [status])
    ts = ['readbuf', 'readbuf', 'readbuf']
    fields, nodes, pool = f.block('modelstate', ts)
    f.br(f.eq(g(f, fields, 4), f.c(1)), 'error', [f.c(MODEL_NULL)], 'model', [fields, nodes, pool])
    fields, nodes, pool = f.block('model', ts)
    modeloff = f.cast(selected(f, fields, 4, 8, 16), 'usize'); modellength = f.cast(selected(f, fields, 4, 12, 20), 'usize')
    good = f.call('_bs_model', [pool, modeloff, modellength], 'bool')
    f.br(good, 'max', [fields, nodes, pool], 'error', [f.c(MODEL)])
    fields, nodes, pool = f.block('max', ts)
    maxvalue = f.sel(f.eq(g(f, fields, 52), f.c(2)), get(f, fields, 64, 8), get(f, fields, 56), 'u64')
    good = f.OR(f.op('bool.not', [present(f, fields, 52, 48)], 'bool'), f.AND(f.cmp('gt', maxvalue, u(f, 0)), f.cmp('le', maxvalue, u(f, 0xffffffff))))
    f.br(good, 'sampling', [fields, nodes, pool], 'error', [f.c(MAX_TOKENS)])
    fields, nodes, pool = f.block('sampling', ts)
    temp = selected(f, fields, 76, 80, 88, 8)
    goodtemp = f.OR(f.op('bool.not', [present(f, fields, 76, 72)], 'bool'), sample_good(f, temp))
    goodtop = f.OR(f.ne(g(f, fields, 96), f.c(2)), sample_good(f, get(f, fields, 104, 8)))
    f.br(f.AND(goodtemp, goodtop), 'unsupported', [fields, nodes, pool], 'error', [f.c(SAMPLING)])
    fields, nodes, pool = f.block('unsupported', ts)
    f.br(f.eq(g(f, fields, 120), f.c(0)), 'extras', [fields, nodes, pool], 'error', [f.c(UNSUPPORTED)])
    fields, nodes, pool = f.block('extras', ts)
    f.ret(f.call('_bs_extras_admit', [nodes, pool, g(f, fields, 112), g(f, fields, 116)], 'u32'))
    status, = f.block('error', ['u32']); f.ret(status); parts.append(f.end())

    # A settings Null still overrides a request value, as Map::extend does.
    for key in KEYS:
        name = '_bs_find_' + key
        f = F(name, ['readbuf', 'readbuf', 'u32'], 'u32'); nodes, pool, root = f.p
        f.j('loop', nodes, pool, root, f.call('_bs_first', [nodes, root], 'u32'))
        ts = ['readbuf', 'readbuf', 'u32', 'u32']
        nodes, pool, root, index = f.block('loop', ts)
        f.br(f.eq(index, f.c(NONE)), 'absent', [], 'key', [nodes, pool, root, index])
        nodes, pool, root, index = f.block('key', ts)
        f.br(node_equal(f, nodes, pool, index, key, True), 'found', [index], 'loop', [nodes, pool, root, f.call('_bs_next', [nodes, index, root], 'u32')])
        index, = f.block('found', ['u32']); f.ret(index); f.block('absent'); f.ret(f.c(NONE)); parts.append(f.end())

    f = F('_bs_publish', ['readbuf', 'readbuf', 'readbuf', 'mutbuf'], '')
    fields, nodes, pool, out = f.p
    for offset in range(0, OUTPUT, 8): put(f, out, offset, u(f, 0), 8)
    put(f, out, 0, f.c(1)); put(f, out, 48, f.c(NONE)); put(f, out, 52, f.c(NONE))
    modeloff, modellength = selected(f, fields, 4, 8, 16), selected(f, fields, 4, 12, 20)
    system = present(f, fields, 36, 24); maximum = present(f, fields, 52, 48)
    temperature = present(f, fields, 76, 72); topp = f.eq(g(f, fields, 96), f.c(2))
    trailing = f.call('_bs_trailing', [pool, f.cast(modeloff, 'usize'), f.cast(modellength, 'usize')], 'bool')
    flags = f.c(0)
    for yes, mask in [(system, 1), (maximum, 2), (temperature, 4), (topp, 8), (trailing, 32)]:
        flags = f.op('bit.or', [flags, f.sel(yes, f.c(mask), f.c(0))], 'u32')
    put(f, out, 4, flags); put(f, out, 8, modeloff); put(f, out, 12, modellength)
    put(f, out, 16, f.sel(system, selected(f, fields, 36, 28, 40), u(f, 0), 'u64'))
    put(f, out, 20, f.sel(system, selected(f, fields, 36, 32, 44), u(f, 0), 'u64'))
    maxvalue = f.sel(f.eq(g(f, fields, 52), f.c(2)), get(f, fields, 64, 8), get(f, fields, 56), 'u64')
    put(f, out, 24, f.sel(maximum, maxvalue, u(f, 0), 'u64'), 8)
    put(f, out, 32, f.sel(temperature, selected(f, fields, 76, 80, 88, 8), u(f, 0), 'u64'), 8)
    put(f, out, 40, f.sel(topp, get(f, fields, 104, 8), u(f, 0), 'u64'), 8)
    f.j('key0', fields, nodes, pool, out)
    ts = ['readbuf', 'readbuf', 'readbuf', 'mutbuf']
    for ki, key in enumerate(KEYS):
        args = f.block('key' + str(ki), ts); fields, nodes, pool, out = args
        chosen = f.call('_bs_find_' + key, [nodes, pool, g(f, fields, 116)], 'u32')
        f.br(f.eq(chosen, f.c(NONE)), 'fallback' + str(ki), args, 'chosen' + str(ki), args + [chosen])
        args = f.block('fallback' + str(ki), ts); fields, nodes, pool, out = args
        chosen = f.call('_bs_find_' + key, [nodes, pool, g(f, fields, 112)], 'u32')
        f.j('chosen' + str(ki), *args, chosen)
        argsx = f.block('chosen' + str(ki), ts + ['u32']); args, chosen = argsx[:-1], argsx[-1]; fields, nodes, pool, out = args
        nextname = 'key' + str(ki + 1) if ki + 1 < len(KEYS) else 'done'
        f.br(f.eq(chosen, f.c(NONE)), nextname, args, 'nonnull' + str(ki), argsx)
        argsx = f.block('nonnull' + str(ki), ts + ['u32']); args, chosen = argsx[:-1], argsx[-1]; fields, nodes, pool, out = args
        f.br(f.eq(r32(f, nodes, chosen, 0), f.c(0)), nextname, args, 'write' + str(ki), argsx)
        argsx = f.block('write' + str(ki), ts + ['u32']); args, chosen = argsx[:-1], argsx[-1]; fields, nodes, pool, out = args
        if key == 'stop_sequences':
            nonempty = f.cmp('gt', r32(f, nodes, chosen, 12), f.c(0))
            put(f, out, 48, f.sel(nonempty, chosen, f.c(NONE)))
            flags = f.call('_bs_output_flags', [out], 'u32')
            put(f, out, 4, f.op('bit.or', [flags, f.sel(nonempty, f.c(64), f.c(0))], 'u32'))
        elif key == 'additional_model_request_fields': put(f, out, 52, chosen)
        elif key == 'enable_prompt_caching':
            flags = f.call('_bs_output_flags', [out], 'u32')
            put(f, out, 4, f.op('bit.or', [flags, f.sel(f.eq(row(f, nodes, chosen, 32, 8), u(f, 1)), f.c(16), f.c(0))], 'u32'))
        else:
            values = ['standard', 'optimized'] if key == 'latency' else ['low', 'medium', 'high', 'xhigh', 'max']
            value = f.c(0)
            for vi, text in enumerate(values, 1): value = f.sel(node_equal(f, nodes, pool, chosen, text), f.c(vi), value)
            put(f, out, 56 if key == 'latency' else 60, value)
        f.j(nextname, *args)
    f.block('done', ts); f.ret(); parts.append(f.end())

    f = F('pc_bedrock_settings_resolve', ['readbuf', 'readbuf', 'readbuf', 'mutbuf'], 'u32')
    fields, nodes, pool, out = f.p
    status = f.call('_bs_admit', [fields, nodes, pool], 'u32')
    f.br(f.eq(status, f.c(0)), 'capacity', f.p, 'error', [status])
    args = f.block('capacity', ['readbuf', 'readbuf', 'readbuf', 'mutbuf']); out = args[-1]
    f.br(f.cmp('ge', n(f, out), z(f, OUTPUT)), 'publish', args, 'error', [f.c(SMALL)])
    args = f.block('publish', ['readbuf', 'readbuf', 'readbuf', 'mutbuf'])
    f.call('_bs_publish', args); f.ret(f.c(0))
    status, = f.block('error', ['u32']); f.ret(status); parts.append(f.end())
    return '\n'.join(parts)


def main():
    parser = argparse.ArgumentParser(description=__doc__); parser.add_argument('--check', action='store_true'); args = parser.parse_args()
    source = render()
    abi = {'schema': 'pipecat.hia.abi.v1', 'dependencies': ['protocol/value_forest'],
           'borrowed_exports': [{'name': 'pc_bedrock_settings_resolve', 'max_extent': MAX}]}
    for path, text in [(HERE / 'bedrock_settings.hia', source), (HERE / 'bedrock_settings.abi.json', json.dumps(abi, indent=2) + '\n')]:
        if args.check:
            if path.read_text() != text: raise SystemExit('generated bytes differ: ' + str(path))
        else: path.write_text(text)
    print(json.dumps({'functions': source.count('\nfn '), 'lines': len(source.splitlines()), 'bytes': len(source.encode())}))


if __name__ == '__main__': main()
