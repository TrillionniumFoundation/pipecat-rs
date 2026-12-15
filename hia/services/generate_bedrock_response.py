#!/usr/bin/env python3
"""Own bounded Converse response collection and first nonempty text extraction."""
from pathlib import Path
import argparse, json, sys
HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / 'protocol'))
from generate_bedrock_admission import F
from generate_json_normalize import allocate, borrow, cleanup, end_loans
MAX = 1 << 20
BAD, SMALL, ALLOC, PROFILE, INTERNAL = range(0x80001801, 0x80001806)
OUTPUT_ZERO, CONTENT_TYPE, RESPONSE_LIMIT, JSON, MISSING, OUTPUT_LIMIT, TRANSPORT, TIMEOUT, HTTP = range(0x80001810, 0x80001819)
EXPORTS = ['pc_bedrock_response_text_size', 'pc_bedrock_response_text_write']
EXPORTS += ['pc_bedrock_response_' + name for name in ('init', 'headers', 'feed', 'eof', 'size', 'finish', 'fail', 'clear')]

def eq(f, a, b): return f.cmp('eq', a, b)
def length(f, buf): return f.cast(f.op('buffer.len', [buf], 'usize'), 'u64')
def load(f, buf, at): return f.call('_br_load', [buf, f.c(at)])
def store(f, buf, at, value): return f.call('_pc_json_store64', [buf, f.c(at), value])
def cleanup_to(f, owners, result): cleanup(f, owners, result)

def render():
    out = ['hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_response\n']
    f = F('_br_load', ['readbuf', 'u64']); buf, at = f.p; value = f.c(0)
    for i in range(8):
        byte = f.cast(f.op('buffer.load', [buf, f.cast(f.add(at, f.c(i)), 'usize')], 'u8'), 'u64')
        value = f.bor(value, f.shl(byte, f.c(8 * i)))
    f.ret(value); out.append(f.end())
    # Fixed ASCII path keys are private, erased owners. Lookup performs complete
    # Value admission, decoded-key last-wins selection and transactional metadata.
    f = F('_br_get', ['readbuf', 'u64', 'u64', 'u32', 'mutbuf'], 'u32', alloc=True)
    for i, key in enumerate((b'output', b'message', b'content')):
        if i: args = f.block('choose' + str(i), ['readbuf', 'u64', 'u64', 'u32', 'mutbuf'])
        else: args = f.p
        f.br(eq(f, args[3], f.c(i, 'u32')), 'key' + str(i), args, 'choose' + str(i + 1), args)
        args = f.block('key' + str(i), ['readbuf', 'u64', 'u64', 'u32', 'mutbuf'])
        owner, ok = allocate(f, f.c(len(key), 'usize'))
        f.br(ok, 'fill' + str(i), args + [owner], 'clean', [owner, f.c(ALLOC, 'u32')])
        args = f.block('fill' + str(i), ['readbuf', 'u64', 'u64', 'u32', 'mutbuf', 'buffer'])
        src, start, stop, code, meta, owner = args; view = borrow(f, owner, True)
        for j, byte in enumerate(key): f.op('buffer.store', [view, f.c(j, 'usize'), f.c(byte, 'u8')])
        end_loans(f, view); view = borrow(f, owner)
        status = f.call('pc_json_object_get_range', [src, f.cast(start, 'usize'), f.cast(stop, 'usize'), view, meta], 'u32')
        end_loans(f, view); f.j('clean', owner, status)
    f.block('choose3', ['readbuf', 'u64', 'u64', 'u32', 'mutbuf']); f.ret(f.c(INTERNAL, 'u32'))
    owner, status = f.block('clean', ['buffer', 'u32']); cleanup_to(f, [owner], status); out.append(f.end())

    f = F('_br_select', ['readbuf', 'u64'], alloc=True); src, stop = f.p
    admitted = f.call('pc_json_value_validate_range', [src, f.c(0, 'usize'), f.cast(stop, 'usize')], 'u32')
    f.br(f.cmp('lt', admitted, f.c(0x80000000, 'u32')), 'allocate', f.p, 'return', [f.c(JSON)])
    src, stop = f.block('allocate', ['readbuf', 'u64']); meta, mok = allocate(f, f.c(32, 'usize')); key, kok = allocate(f, f.c(4, 'usize'))
    f.br(f.both(mok, kok), 'fill', [src, stop, meta, key], 'clean', [meta, key, f.c(ALLOC)])
    src, stop, meta, key = f.block('fill', ['readbuf', 'u64', 'buffer', 'buffer']); view = borrow(f, key, True)
    for i, byte in enumerate(b'text'): f.op('buffer.store', [view, f.c(i, 'usize'), f.c(byte, 'u8')])
    end_loans(f, view); f.j('path0', src, f.c(0), stop, meta, key)
    path_types = ['readbuf', 'u64', 'u64', 'buffer', 'buffer']
    for i, kind in enumerate((1, 1, 2)):
        args = f.block('path' + str(i), path_types); src, start, stop, meta, key = args; mv = borrow(f, meta, True)
        status = f.call('_br_get', [src, start, stop, f.c(i, 'u32'), mv], 'u32'); end_loans(f, mv)
        missing = f.either(eq(f, status, f.c(0x80000005, 'u32')), eq(f, status, f.c(0x80000006, 'u32')))
        error = f.sel(missing, f.c(MISSING), f.sel(eq(f, status, f.c(ALLOC, 'u32')), f.c(ALLOC), f.c(INTERNAL)))
        f.br(eq(f, status, f.c(0, 'u32')), 'kind' + str(i), args, 'clean', [meta, key, error])
        args = f.block('kind' + str(i), path_types); src, start, stop, meta, key = args; mv = borrow(f, meta)
        actual, first, size = load(f, mv, 0), load(f, mv, 8), load(f, mv, 16); end_loans(f, mv)
        f.br(eq(f, actual, f.c(kind)), 'path' + str(i + 1) if i < 2 else 'array', [src, first, f.add(first, size), meta, key], 'clean', [meta, key, f.c(MISSING)])
    args = f.block('array', path_types); src, start, stop, meta, key = args
    f.j('loop', src, f.add(start, f.c(1)), stop, meta, key)
    args = f.block('loop', path_types); src, at, stop, meta, key = args; at = f.call('_pc_json_ws', [src, at, stop])
    byte = f.call('_pc_json_byte', [src, at]); f.br(eq(f, byte, f.c(93)), 'clean', [meta, key, f.c(0)], 'element', [src, at, stop, meta, key])
    args = f.block('element', path_types); src, at, stop, meta, key = args
    end = f.band(f.call('_pc_json_value', [src, at, stop, f.c(2)]), f.c(0xffffffff))
    f.br(f.cmp('lt', end, f.c(0x80000000)), 'lookup', args + [end], 'clean', [meta, key, f.c(INTERNAL)])
    elem_types = path_types + ['u64']; args = f.block('lookup', elem_types); src, at, stop, meta, key, end = args
    kv, mv = borrow(f, key), borrow(f, meta, True)
    status = f.call('pc_json_object_get_range', [src, f.cast(at, 'usize'), f.cast(end, 'usize'), kv, mv], 'u32'); end_loans(f, kv, mv)
    f.br(eq(f, status, f.c(0, 'u32')), 'text_kind', args, 'lookup_error', args + [status])
    args = f.block('lookup_error', elem_types + ['u32']); src, at, stop, meta, key, end, status = args
    skip = f.either(eq(f, status, f.c(0x80000005, 'u32')), eq(f, status, f.c(0x80000006, 'u32')))
    f.br(skip, 'next', args[:-1], 'clean', [meta, key, f.c(INTERNAL)])
    args = f.block('text_kind', elem_types); src, at, stop, meta, key, end = args; mv = borrow(f, meta)
    kind, start, size = load(f, mv, 0), load(f, mv, 8), load(f, mv, 16); end_loans(f, mv)
    f.br(eq(f, kind, f.c(3)), 'text_size', args + [start, f.add(start, size)], 'next', args)
    args = f.block('text_size', elem_types + ['u64', 'u64']); src, at, stop, meta, key, end, start, last = args
    count = f.call('pc_json_string_unquote_range_len', [src, f.cast(start, 'usize'), f.cast(last, 'usize')], 'u32')
    f.br(f.cmp('lt', count, f.c(0x80000000, 'u32')), 'nonempty', args + [count], 'clean', [meta, key, f.c(INTERNAL)])
    args = f.block('nonempty', elem_types + ['u64', 'u64', 'u32']); src, at, stop, meta, key, end, start, last, count = args
    f.br(eq(f, count, f.c(0, 'u32')), 'next', args[:6], 'clean', [meta, key, f.bor(f.shl(start, f.c(32)), last)])
    args = f.block('next', elem_types); src, at, stop, meta, key, end = args
    at = f.call('_pc_json_ws', [src, end, stop]); byte = f.call('_pc_json_byte', [src, at])
    f.j('loop', src, f.sel(eq(f, byte, f.c(44)), f.add(at, f.c(1)), at), stop, meta, key)
    meta, key, result = f.block('clean', ['buffer', 'buffer', 'u64']); cleanup_to(f, [meta, key], result)
    result, = f.block('return', ['u64']); f.ret(result); out.append(f.end())
    out.extend(text_driver())
    out.extend(owner_driver())
    return '\n'.join(out)

def text_driver():
    out = []; types = ['readbuf', 'u64', 'u64', 'mutbuf', 'mutbuf', 'u32']
    f = F('_br_text', types, 'u32', alloc=True)
    f.br(eq(f, f.p[2], f.c(0)), 'return', [f.c(OUTPUT_ZERO, 'u32')], 'select', f.p)
    args = f.block('select', types); result = f.call('_br_select', args[:2])
    f.br(eq(f, result, f.c(0)), 'capacity', args + [f.c(0), f.c(0), f.c(0)], 'selected', args + [result])
    args = f.block('selected', types + ['u64']); result = args[-1]; stop = f.band(result, f.c(0xffffffff))
    f.br(f.cmp('lt', stop, f.c(0x80000000)), 'measure', args, 'return', [f.cast(stop, 'u32')])
    args = f.block('measure', types + ['u64']); src, size, limit, outbuf, meta, writing, result = args
    start, stop = f.shr(result, f.c(32)), f.band(result, f.c(0xffffffff))
    count = f.call('pc_json_string_unquote_range_len', [src, f.cast(start, 'usize'), f.cast(stop, 'usize')], 'u32')
    f.br(f.cmp('lt', count, f.c(0x80000000, 'u32')), 'limit', args + [f.cast(count, 'u64')], 'return', [f.c(INTERNAL, 'u32')])
    args = f.block('limit', types + ['u64', 'u64']); count = args[-1]
    f.br(f.cmp('le', count, args[2]), 'capacity', args[:6] + [args[6], count, f.c(1)], 'return', [f.c(OUTPUT_LIMIT, 'u32')])
    captypes = types + ['u64', 'u64', 'u64']; args = f.block('capacity', captypes)
    src, size, limit, outbuf, meta, writing, result, count, some = args
    fit = f.both(f.cmp('ge', length(f, meta), f.c(16)), f.either(eq(f, writing, f.c(0, 'u32')), f.cmp('ge', length(f, outbuf), count)))
    f.br(fit, 'mode', args, 'return', [f.c(SMALL, 'u32')])
    args = f.block('mode', captypes); f.br(f.either(eq(f, args[5], f.c(0, 'u32')), eq(f, args[-1], f.c(0))), 'metadata', args, 'allocate', args)
    args = f.block('allocate', captypes); owner, ok = allocate(f, f.cast(args[-2], 'usize'))
    f.br(ok, 'decode', args + [owner], 'clean', [owner, f.c(ALLOC, 'u32')])
    args = f.block('decode', captypes + ['buffer']); src, size, limit, outbuf, meta, writing, result, count, some, owner = args
    view = borrow(f, owner, True); start, stop = f.shr(result, f.c(32)), f.band(result, f.c(0xffffffff))
    written = f.call('pc_json_string_unquote_range', [src, f.cast(start, 'usize'), f.cast(stop, 'usize'), view], 'u32'); end_loans(f, view)
    f.br(eq(f, f.cast(written, 'u64'), count), 'copy', args, 'clean', [owner, f.c(INTERNAL, 'u32')])
    args = f.block('copy', captypes + ['buffer']); src, size, limit, outbuf, meta, writing, result, count, some, owner = args
    view = borrow(f, owner); f.op('buffer.copy_range', [outbuf, view, f.c(0, 'usize'), f.c(0, 'usize'), f.cast(count, 'usize')]); end_loans(f, view)
    store(f, meta, 0, some); store(f, meta, 8, count); f.j('clean', owner, f.c(0, 'u32'))
    args = f.block('metadata', captypes); store(f, args[4], 0, args[-1]); store(f, args[4], 8, args[-2]); f.ret(f.c(0, 'u32'))
    owner, status = f.block('clean', ['buffer', 'u32']); cleanup_to(f, [owner], status)
    status, = f.block('return', ['u32']); f.ret(status); out.append(f.end())
    f = F(EXPORTS[1], ['readbuf', 'u64', 'mutbuf', 'mutbuf'], 'u32', alloc=True)
    src, limit, outbuf, meta = f.p; f.ret(f.call('_br_text', [src, length(f, src), limit, outbuf, meta, f.c(1, 'u32')], 'u32')); out.append(f.end())
    f = F(EXPORTS[0], ['readbuf', 'u64', 'mutbuf'], 'u32', alloc=True)
    src, limit, meta = f.p; owner, ok = allocate(f, f.c(0, 'usize')); view = borrow(f, owner, True)
    status = f.call('_br_text', [src, length(f, src), limit, view, meta, f.c(0, 'u32')], 'u32'); end_loans(f, view); cleanup_to(f, [owner], status); out.append(f.end())
    return out

def mload(f, buf, at): return f.call('_br_load_mut', [buf, f.c(at)])
def owner_gate(f, types, phase):
    state, data = f.p[:2]
    valid = f.call('_br_state', [state, length(f, data)], 'u32')
    f.br(eq(f, valid, f.c(0, 'u32')), 'phase', f.p, 'return', [valid])
    args = f.block('phase', types); actual = mload(f, args[0], 16)
    f.br(eq(f, actual, f.c(4)), 'terminal', args, 'active', args)
    args = f.block('terminal', types); f.ret(f.cast(mload(f, args[0], 56), 'u32'))
    args = f.block('active', types)
    f.br(eq(f, mload(f, args[0], 16), f.c(phase)), 'work', args, 'return', [f.c(BAD, 'u32')])
    return f.block('work', types)

def owner_driver():
    out = []
    f = F('_br_load_mut', ['mutbuf', 'u64']); buf, at = f.p; value = f.c(0)
    for i in range(8):
        byte = f.cast(f.op('buffer.load', [buf, f.cast(f.add(at, f.c(i)), 'usize')], 'u8'), 'u64')
        value = f.bor(value, f.shl(byte, f.c(8 * i)))
    f.ret(value); out.append(f.end())
    f = F('_br_state', ['mutbuf', 'u64'], 'u32'); state, capacity = f.p
    f.br(f.cmp('ge', length(f, state), f.c(128)), 'fields', f.p, 'return', [f.c(BAD, 'u32')])
    state, capacity = f.block('fields', ['mutbuf', 'u64'])
    magic, version, phase, used, cap, response, output, status, http, some, text, known, declared, chunks, r0, r1 = [mload(f, state, i * 8) for i in range(16)]
    valid = eq(f, magic, f.c(0x31535242))
    checks = [eq(f, version, f.c(1)), f.cmp('le', phase, f.c(4)),
              eq(f, cap, capacity), f.cmp('le', cap, f.c(MAX)),
              f.cmp('ge', response, f.c(1)), f.cmp('le', response, f.c(1 << 28)),
              f.cmp('ge', cap, f.sel(f.cmp('lt', response, f.c(MAX)), response, f.c(MAX))),
              f.cmp('gt', output, f.c(0)), f.cmp('le', used, cap), f.cmp('le', used, response),
              f.cmp('le', chunks, used), f.cmp('le', known, f.c(1)),
              f.cmp('le', some, f.c(1)), f.cmp('le', text, output), f.cmp('le', text, f.c(MAX)),
              eq(f, r0, f.c(0)), eq(f, r1, f.c(0)),
              f.sel(eq(f, known, f.c(0)), eq(f, declared, f.c(0)), f.cmp('le', declared, response), 'bool')]
    for check in checks: valid = f.both(valid, check)
    f.br(valid, 'phase_fields', [state, phase, used, status, http, some, text, known, declared, chunks], 'return', [f.c(BAD, 'u32')])
    pt = ['mutbuf'] + ['u64'] * 9
    args = f.block('phase_fields', pt); state, phase, used, status, http, some, text, known, declared, chunks = args
    f.br(eq(f, phase, f.c(0)), 'new', args, 'not_new', args)
    args = f.block('new', pt); state, phase, used, status, http, some, text, known, declared, chunks = args
    valid = eq(f, used, f.c(0))
    for value in (status, http, some, text, known, declared, chunks): valid = f.both(valid, eq(f, value, f.c(0)))
    f.j('return', f.sel(valid, f.c(0, 'u32'), f.c(BAD, 'u32'), 'u32'))
    args = f.block('not_new', pt); state, phase, used, status, http, some, text, known, declared, chunks = args
    f.br(eq(f, phase, f.c(4)), 'failed', args, 'http', args)
    args = f.block('failed', pt); state, phase, used, status, http, some, text, known, declared, chunks = args
    valid = f.both(f.cmp('ge', status, f.c(CONTENT_TYPE)), f.cmp('le', status, f.c(HTTP)))
    valid = f.both(valid, f.either(eq(f, http, f.c(0)), f.both(f.cmp('ge', http, f.c(100)), f.cmp('le', http, f.c(999)))))
    for value in (used, chunks, some, text): valid = f.both(valid, eq(f, value, f.c(0)))
    f.j('return', f.sel(valid, f.c(0, 'u32'), f.c(BAD, 'u32'), 'u32'))
    args = f.block('http', pt); state, phase, used, status, http, some, text, known, declared, chunks = args
    valid = f.both(eq(f, status, f.c(0)), f.both(f.cmp('ge', http, f.c(200)), f.cmp('le', http, f.c(299))))
    f.br(valid, 'live', args, 'return', [f.c(BAD, 'u32')])
    args = f.block('live', pt); state, phase, used, status, http, some, text, known, declared, chunks = args
    f.br(eq(f, phase, f.c(3)), 'done', args, 'collecting', args)
    args = f.block('done', pt); state, phase, used, status, http, some, text, known, declared, chunks = args
    valid = f.both(eq(f, used, f.c(0)), eq(f, chunks, f.c(0)))
    valid = f.both(valid, f.sel(eq(f, some, f.c(0)), eq(f, text, f.c(0)), f.cmp('gt', text, f.c(0)), 'bool'))
    f.j('return', f.sel(valid, f.c(0, 'u32'), f.c(BAD, 'u32'), 'u32'))
    args = f.block('collecting', pt); state, phase, used, status, http, some, text, known, declared, chunks = args
    valid = f.both(eq(f, some, f.c(0)), eq(f, text, f.c(0)))
    known_ok = f.sel(eq(f, phase, f.c(2)), eq(f, used, declared), f.cmp('le', used, declared), 'bool')
    valid = f.both(valid, f.either(eq(f, known, f.c(0)), known_ok))
    f.j('return', f.sel(valid, f.c(0, 'u32'), f.c(BAD, 'u32'), 'u32'))
    status, = f.block('return', ['u32']); f.ret(status); out.append(f.end())

    f = F('_br_latch', ['mutbuf', 'mutbuf', 'u32'], 'u32'); state, data, status = f.p
    f.op('buffer.fill', [data, f.c(0, 'u8')])
    for at, value in ((16, f.c(4)), (24, f.c(0)), (56, f.cast(status, 'u64')), (72, f.c(0)), (80, f.c(0)), (104, f.c(0))): store(f, state, at, value)
    f.ret(status); out.append(f.end())

    f = F('_br_mime', ['readbuf'], 'u32'); data, = f.p; size = length(f, data)
    f.j('scan', data, f.c(0), size, size)
    data, at, size, stop = f.block('scan', ['readbuf'] + ['u64'] * 3)
    f.br(f.cmp('lt', at, size), 'byte', [data, at, size, stop], 'left', [data, f.c(0), stop])
    data, at, size, stop = f.block('byte', ['readbuf'] + ['u64'] * 3)
    byte = f.cast(f.op('buffer.load', [data, f.cast(at, 'usize')], 'u8'), 'u64')
    valid = f.either(eq(f, byte, f.c(9)), f.both(f.cmp('ge', byte, f.c(32)), f.cmp('le', byte, f.c(126))))
    semi = f.both(eq(f, byte, f.c(59)), eq(f, stop, size))
    f.br(valid, 'scan', [data, f.add(at, f.c(1)), size, f.sel(semi, at, stop)], 'return', [f.c(CONTENT_TYPE, 'u32')])
    data, start, stop = f.block('left', ['readbuf', 'u64', 'u64'])
    f.br(f.cmp('lt', start, stop), 'left_byte', [data, start, stop], 'return', [f.c(CONTENT_TYPE, 'u32')])
    data, start, stop = f.block('left_byte', ['readbuf', 'u64', 'u64'])
    byte = f.cast(f.op('buffer.load', [data, f.cast(start, 'usize')], 'u8'), 'u64')
    ws = f.either(eq(f, byte, f.c(9)), eq(f, byte, f.c(32)))
    f.br(ws, 'left', [data, f.add(start, f.c(1)), stop], 'right', [data, start, stop])
    data, start, stop = f.block('right', ['readbuf', 'u64', 'u64'])
    f.br(f.cmp('lt', start, stop), 'right_byte', [data, start, stop], 'return', [f.c(CONTENT_TYPE, 'u32')])
    data, start, stop = f.block('right_byte', ['readbuf', 'u64', 'u64'])
    byte = f.cast(f.op('buffer.load', [data, f.cast(f.sub(stop, f.c(1)), 'usize')], 'u8'), 'u64')
    ws = f.either(eq(f, byte, f.c(9)), eq(f, byte, f.c(32)))
    f.br(ws, 'right', [data, start, f.sub(stop, f.c(1))], 'span', [data, start, stop])
    data, start, stop = f.block('span', ['readbuf', 'u64', 'u64'])
    f.br(eq(f, f.sub(stop, start), f.c(16)), 'match', [data, start], 'return', [f.c(CONTENT_TYPE, 'u32')])
    data, start = f.block('match', ['readbuf', 'u64']); match = eq(f, f.c(0), f.c(0))
    for i, expected in enumerate(b'application/json'):
        byte = f.op('buffer.load', [data, f.cast(f.add(start, f.c(i)), 'usize')], 'u8')
        match = f.both(match, eq(f, byte, f.c(expected, 'u8')))
    f.j('return', f.sel(match, f.c(0, 'u32'), f.c(CONTENT_TYPE, 'u32'), 'u32'))
    status, = f.block('return', ['u32']); f.ret(status); out.append(f.end())

    types = ['mutbuf', 'mutbuf', 'u64', 'u64']
    f = F('pc_bedrock_response_init', types, 'u32'); state, data, response, output = f.p
    f.br(eq(f, output, f.c(0)), 'return', [f.c(OUTPUT_ZERO, 'u32')], 'limits', f.p)
    state, data, response, output = f.block('limits', types)
    valid = f.both(f.cmp('ge', response, f.c(1)), f.cmp('le', response, f.c(1 << 28)))
    f.br(valid, 'capacity', [state, data, response, output], 'return', [f.c(BAD, 'u32')])
    state, data, response, output = f.block('capacity', types)
    need = f.sel(f.cmp('lt', response, f.c(MAX)), response, f.c(MAX))
    valid = f.both(f.cmp('ge', length(f, state), f.c(128)), f.cmp('ge', length(f, data), need))
    f.br(valid, 'publish', [state, data, response, output], 'return', [f.c(SMALL, 'u32')])
    state, data, response, output = f.block('publish', types); f.op('buffer.fill', [data, f.c(0, 'u8')])
    for i in range(16): store(f, state, i * 8, f.c(0))
    for at, value in ((0, f.c(0x31535242)), (8, f.c(1)), (32, length(f, data)), (40, response), (48, output)): store(f, state, at, value)
    f.ret(f.c(0, 'u32')); status, = f.block('return', ['u32']); f.ret(status); out.append(f.end())

    types = ['mutbuf', 'mutbuf', 'u32', 'readbuf', 'u32', 'u64']
    f = F('pc_bedrock_response_headers', types, 'u32'); args = owner_gate(f, types, 0)
    state, data, status, content_type, known, declared = args
    valid = f.both(f.cmp('ge', status, f.c(100, 'u32')), f.cmp('le', status, f.c(999, 'u32')))
    valid = f.both(valid, f.cmp('le', known, f.c(1, 'u32')))
    valid = f.both(valid, f.either(eq(f, known, f.c(1, 'u32')), eq(f, declared, f.c(0))))
    f.br(valid, 'http_status', args, 'return', [f.c(BAD, 'u32')])
    args = f.block('http_status', types); state, data, status, content_type, known, declared = args
    # After carrier validation, semantic terminal failures may erase collection.
    store(f, state, 64, f.cast(status, 'u64'))
    success = f.both(f.cmp('ge', status, f.c(200, 'u32')), f.cmp('le', status, f.c(299, 'u32')))
    f.br(success, 'mime', args, 'failure', [state, data, f.c(HTTP, 'u32')])
    args = f.block('mime', types); state, data, status, content_type, known, declared = args
    result = f.call('_br_mime', [content_type], 'u32')
    f.br(eq(f, result, f.c(0, 'u32')), 'declared', args, 'failure', [state, data, result])
    args = f.block('declared', types); state, data, status, content_type, known, declared = args
    too_large = f.both(eq(f, known, f.c(1, 'u32')), f.cmp('gt', declared, mload(f, state, 40)))
    f.br(too_large, 'failure', [state, data, f.c(RESPONSE_LIMIT, 'u32')], 'accept', args)
    args = f.block('accept', types); state, data, status, content_type, known, declared = args
    store(f, state, 16, f.c(1)); store(f, state, 88, f.cast(known, 'u64')); store(f, state, 96, declared); f.ret(f.c(0, 'u32'))
    state, data, result = f.block('failure', ['mutbuf', 'mutbuf', 'u32']); f.ret(f.call('_br_latch', [state, data, result], 'u32'))
    result, = f.block('return', ['u32']); f.ret(result); out.append(f.end())

    types = ['mutbuf', 'mutbuf', 'readbuf']
    f = F('pc_bedrock_response_feed', types, 'u32'); args = owner_gate(f, types, 1); state, data, chunk = args
    used, count, response = mload(f, state, 24), length(f, chunk), mload(f, state, 40)
    f.br(f.cmp('gt', count, f.sub(response, used)), 'failure', [state, data, f.c(RESPONSE_LIMIT, 'u32')], 'profile', args)
    args = f.block('profile', types); state, data, chunk = args; total = f.add(mload(f, state, 24), length(f, chunk))
    f.br(f.cmp('gt', total, f.c(MAX)), 'return', [f.c(PROFILE, 'u32')], 'extent', args)
    args = f.block('extent', types); state, data, chunk = args; used, count = mload(f, state, 24), length(f, chunk)
    # A real HTTP decoder never delivers bytes beyond its declared body extent.
    fits = f.either(eq(f, mload(f, state, 88), f.c(0)), f.cmp('le', f.add(used, count), mload(f, state, 96)))
    f.br(fits, 'copy', args, 'return', [f.c(BAD, 'u32')])
    args = f.block('copy', types); state, data, chunk = args; used, count = mload(f, state, 24), length(f, chunk)
    f.op('buffer.copy_range', [data, chunk, f.cast(used, 'usize'), f.c(0, 'usize'), f.cast(count, 'usize')])
    store(f, state, 24, f.add(used, count))
    store(f, state, 104, f.add(mload(f, state, 104), f.bit(f.cmp('gt', count, f.c(0)))))
    f.ret(f.c(0, 'u32'))
    state, data, result = f.block('failure', ['mutbuf', 'mutbuf', 'u32']); f.ret(f.call('_br_latch', [state, data, result], 'u32'))
    result, = f.block('return', ['u32']); f.ret(result); out.append(f.end())

    types = ['mutbuf', 'mutbuf']
    f = F('pc_bedrock_response_eof', types, 'u32'); args = owner_gate(f, types, 1); state, data = args
    truncated = f.both(eq(f, mload(f, state, 88), f.c(1)), f.cmp('ne', mload(f, state, 24), mload(f, state, 96)))
    f.br(truncated, 'failure', args, 'accept', args)
    state, data = f.block('accept', types); store(f, state, 16, f.c(2)); f.ret(f.c(0, 'u32'))
    state, data = f.block('failure', types); f.ret(f.call('_br_latch', [state, data, f.c(TRANSPORT, 'u32')], 'u32'))
    result, = f.block('return', ['u32']); f.ret(result); out.append(f.end())

    types = ['mutbuf', 'mutbuf', 'u32']
    f = F('pc_bedrock_response_fail', types, 'u32'); state, data, kind = f.p
    valid = f.call('_br_state', [state, length(f, data)], 'u32')
    f.br(eq(f, valid, f.c(0, 'u32')), 'phase', f.p, 'return', [valid])
    state, data, kind = f.block('phase', types); phase = mload(f, state, 16)
    valid = f.both(f.cmp('le', phase, f.c(1)), f.cmp('le', kind, f.c(1, 'u32')))
    f.br(valid, 'failure', [state, data, kind], 'return', [f.c(BAD, 'u32')])
    state, data, kind = f.block('failure', types); status = f.sel(eq(f, kind, f.c(0, 'u32')), f.c(TRANSPORT, 'u32'), f.c(TIMEOUT, 'u32'), 'u32')
    f.ret(f.call('_br_latch', [state, data, status], 'u32'))
    result, = f.block('return', ['u32']); f.ret(result); out.append(f.end())

    f = F('pc_bedrock_response_clear', ['mutbuf', 'mutbuf'], 'u32'); state, data = f.p
    f.br(f.cmp('ge', length(f, state), f.c(128)), 'erase', f.p, 'return', [f.c(SMALL, 'u32')])
    state, data = f.block('erase', ['mutbuf', 'mutbuf']); f.op('buffer.fill', [data, f.c(0, 'u8')])
    for i in range(16): store(f, state, i * 8, f.c(0))
    f.ret(f.c(0, 'u32')); result, = f.block('return', ['u32']); f.ret(result); out.append(f.end())

    f = F('_br_copy_mut', ['mutbuf', 'mutbuf', 'u64'], 'u32'); f.j('loop', *f.p, f.c(0))
    dst, src, count, at = f.block('loop', ['mutbuf', 'mutbuf', 'u64', 'u64'])
    f.br(f.cmp('lt', at, count), 'byte', [dst, src, count, at], 'done', [])
    dst, src, count, at = f.block('byte', ['mutbuf', 'mutbuf', 'u64', 'u64'])
    byte = f.op('buffer.load', [src, f.cast(at, 'usize')], 'u8'); f.op('buffer.store', [dst, f.cast(at, 'usize'), byte])
    f.j('loop', dst, src, count, f.add(at, f.c(1)))
    f.block('done'); f.ret(f.c(0, 'u32')); out.append(f.end())

    types = ['mutbuf', 'mutbuf', 'mutbuf', 'mutbuf', 'u32']
    f = F('_br_owner_text', types, 'u32', alloc=True); args = owner_gate(f, types, 2); state, data, output, meta, writing = args
    owner, ok = allocate(f, f.cast(mload(f, state, 24), 'usize'))
    f.br(ok, 'copy', args + [owner], 'clean_failure', [owner, f.c(ALLOC, 'u32')])
    args = f.block('copy', types + ['buffer']); state, data, output, meta, writing, owner = args
    view = borrow(f, owner, True); f.call('_br_copy_mut', [view, data, mload(f, state, 24)], 'u32'); end_loans(f, view)
    view = borrow(f, owner)
    status = f.call('_br_text', [view, mload(f, state, 24), mload(f, state, 48), output, meta, writing], 'u32'); end_loans(f, view)
    # Every owner is erased before returning; persistent collection is changed
    # only by successful finish or a terminal semantic finish error.
    from generate_json_number_format import clear
    clear(f, owner)
    f.br(eq(f, writing, f.c(0, 'u32')), 'return', [status], 'finished', args[:5] + [status])
    args = f.block('finished', types + ['u32']); state, data, output, meta, writing, status = args
    f.br(eq(f, status, f.c(0, 'u32')), 'publish', args[:5], 'failed', args)
    args = f.block('failed', types + ['u32']); state, data, output, meta, writing, status = args
    terminal = f.either(eq(f, status, f.c(JSON, 'u32')), f.either(eq(f, status, f.c(MISSING, 'u32')), eq(f, status, f.c(OUTPUT_LIMIT, 'u32'))))
    f.br(terminal, 'latch', [state, data, status], 'return', [status])
    state, data, status = f.block('latch', ['mutbuf', 'mutbuf', 'u32']); f.ret(f.call('_br_latch', [state, data, status], 'u32'))
    state, data, output, meta, writing = f.block('publish', types)
    some, count = mload(f, meta, 0), mload(f, meta, 8)
    f.op('buffer.fill', [data, f.c(0, 'u8')])
    for at, value in ((16, f.c(3)), (24, f.c(0)), (72, some), (80, count), (104, f.c(0))): store(f, state, at, value)
    f.ret(f.c(0, 'u32'))
    owner, status = f.block('clean_failure', ['buffer', 'u32']); cleanup_to(f, [owner], status)
    status, = f.block('return', ['u32']); f.ret(status); out.append(f.end())

    f = F('pc_bedrock_response_finish', ['mutbuf'] * 4, 'u32', alloc=True)
    f.ret(f.call('_br_owner_text', f.p + [f.c(1, 'u32')], 'u32')); out.append(f.end())
    f = F('pc_bedrock_response_size', ['mutbuf'] * 3, 'u32', alloc=True); state, data, meta = f.p
    owner, ok = allocate(f, f.c(0, 'usize')); view = borrow(f, owner, True)
    status = f.call('_br_owner_text', [state, data, view, meta, f.c(0, 'u32')], 'u32'); end_loans(f, view); cleanup_to(f, [owner], status); out.append(f.end())
    return out

def main():
    parser = argparse.ArgumentParser(description=__doc__); parser.add_argument('--check', action='store_true'); args = parser.parse_args()
    abi = dict(schema='pipecat.hia.abi.v1', dependencies=['protocol/json_access'], borrowed_exports=[dict(name=name, max_extent=MAX) for name in EXPORTS])
    for path, data in ((HERE / 'bedrock_response.hia', render()), (HERE / 'bedrock_response.abi.json', json.dumps(abi, indent=2) + '\n')):
        if args.check:
            if not path.is_file() or path.read_text() != data: raise SystemExit('generated source differs: ' + str(path))
        else: path.write_text(data)

if __name__ == '__main__': main()
