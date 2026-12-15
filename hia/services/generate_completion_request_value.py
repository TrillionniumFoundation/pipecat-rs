#!/usr/bin/env python3
"""Emit source-compatible Value -> CompletionRequest schema and settings view."""
from pathlib import Path
import argparse, json
from generate_context_value import F, clear, eq, both, anyof, length, rd, kind, loan, end, alloc

HERE = Path(__file__).resolve().parent
MAX = 1 << 20
NONE = (1 << 64) - 1
FOREST, INDEX, SCHEMA, SMALL, ALLOC, LIMIT = range(0x80000e01, 0x80000e07)
LLM = ['base', 'system_instruction', 'temperature', 'max_tokens', 'top_p',
       'top_k', 'frequency_penalty', 'presence_penalty', 'seed',
       'filter_incomplete_user_turns', 'user_turn_completion_config']
REQUEST = ['settings', 'model', 'context', 'system_instruction', 'temperature', 'max_tokens', 'extra']
CONFIG = ['instructions', 'complete_marker', 'incomplete_short_marker', 'incomplete_long_marker',
          'incomplete_short_timeout', 'incomplete_long_timeout', 'incomplete_short_prompt', 'incomplete_long_prompt']
NAMES = sorted(set(LLM + REQUEST + CONFIG + ['state', 'value', 'not_given', 'null']))
IDS = {name: i for i, name in enumerate(NAMES)}

def store(f, output, at, value, width=4):
    return f.call('_cval_store', [output, f.c(at) if isinstance(at, int) else at, value, f.c(width)])

def field(f, nodes, strings, root, ordinal, name):
    return f.call('_rq_field', [nodes, strings, root, f.c(ordinal), f.c(IDS[name])])

def gate(f, condition, values, types, label):
    f.br(condition, label, values, 'bad', [])
    return f.block(label, types)

def error(f):
    f.block('bad'); f.ret(f.c(SCHEMA))

def emit_fields(out):
    f = F('_rq_name', ['readbuf', 'u64', 'u64']); f.j('name0', *f.p)
    for index, name in enumerate(NAMES):
        p, at, size = f.block('name' + str(index), ['readbuf', 'u64', 'u64'])
        next_name = 'name' + str(index + 1)
        f.br(eq(f, size, f.c(len(name))), 'bytes' + str(index), [p, at, size], next_name, [p, at, size])
        p, at, size = f.block('bytes' + str(index), ['readbuf', 'u64', 'u64']); matches = f.c(True, 'bool')
        for offset, byte in enumerate(name.encode()):
            matches = f.both(matches, eq(f, f.op('buffer.load', [p, f.cast(f.add(at, f.c(offset)), 'usize')], 'u8'), f.c(byte, 'u8')))
        f.br(matches, 'found' + str(index), [], next_name, [p, at, size])
        f.block('found' + str(index)); f.ret(f.c(index))
    f.block('name' + str(len(NAMES)), ['readbuf', 'u64', 'u64']); f.ret(f.c(NONE)); out.append(f.end())

    t = ['readbuf', 'readbuf'] + ['u64'] * 3
    f = F('_rq_field', t); n, p, root, ordinal, wanted = f.p; tag = kind(f, n, root)
    a = gate(f, anyof(f, eq(f, tag, f.c(6)), eq(f, tag, f.c(7))), f.p + [tag], t + ['u64'], 'start')
    n, p, root, ordinal, wanted, tag = a
    f.j('loop', n, p, ordinal, wanted, tag, f.add(root, f.c(1)), rd(f, n, root, 8), f.c(0))
    t = ['readbuf', 'readbuf'] + ['u64'] * 6
    a = f.block('loop', t); n, p, ordinal, wanted, tag, current, stop, position = a
    f.br(f.cmp('lt', current, stop), 'match', a, 'bad', [])
    a = f.block('match', t); n, p, ordinal, wanted, tag, current, stop, position = a
    name = f.call('_rq_name', [p, rd(f, n, current, 24), rd(f, n, current, 28)])
    matches = anyof(f, both(f, eq(f, tag, f.c(6)), eq(f, position, ordinal)),
                   both(f, eq(f, tag, f.c(7)), eq(f, name, wanted)))
    f.br(matches, 'found', [current], 'loop', a[:5] + [rd(f, n, current, 8), stop, f.add(position, f.c(1))])
    current, = f.block('found', ['u64']); f.ret(current)
    f.block('bad'); f.ret(f.c(NONE)); out.append(f.end())

def emit_primitives(out):
    t = ['readbuf', 'mutbuf', 'u64', 'u64', 'u64']
    f = F('_rq_string', t); n, s, node, at, optional = f.p; tag = kind(f, n, node)
    f.br(anyof(f, eq(f, tag, f.c(NONE)), eq(f, tag, f.c(0))), 'absent', [optional], 'present', f.p + [tag])
    optional, = f.block('absent', ['u64']); f.ret(f.sel(eq(f, optional, f.c(1)), f.c(0), f.c(SCHEMA)))
    a = f.block('present', t + ['u64']); n, s, node, at, optional, tag = a
    n, s, node, at, optional = gate(f, eq(f, tag, f.c(5)), a[:-1], t, 'write')
    store(f, s, at, rd(f, n, node, 16)); store(f, s, f.add(at, f.c(4)), rd(f, n, node, 20))
    f.ret(f.c(1)); error(f); out.append(f.end())

    # kind = 0 u32, 1 u64, 2 i64, 3 f64. Integer -> f64 uses the
    # existing integer-only round-to-nearest-even binary64 implementation.
    f = F('_rq_number', t); n, s, node, at, wanted = f.p; tag = kind(f, n, node)
    a = gate(f, anyof(f, eq(f, tag, f.c(2)), eq(f, tag, f.c(3)), eq(f, tag, f.c(4))), f.p + [tag], t + ['u64'], 'number')
    n, s, node, at, wanted, tag = a; value = rd(f, n, node, 32, 8)
    f.br(eq(f, wanted, f.c(3)), 'float', [s, at, tag, value], 'integer', [s, at, wanted, tag, value])
    s, at, wanted, tag, value = f.block('integer', ['mutbuf'] + ['u64'] * 4)
    unsigned = eq(f, tag, f.c(2)); signed = eq(f, tag, f.c(3))
    valid = anyof(f, both(f, eq(f, wanted, f.c(0)), unsigned, f.cmp('le', value, f.c(0xffffffff))),
                  both(f, eq(f, wanted, f.c(1)), unsigned),
                  both(f, eq(f, wanted, f.c(2)), anyof(f, signed, both(f, unsigned, f.cmp('le', value, f.c((1 << 63) - 1))))))
    width = f.sel(eq(f, wanted, f.c(0)), f.c(4), f.c(8))
    f.br(valid, 'write', [s, at, value, width], 'bad', [])
    s, at, tag, value = f.block('float', ['mutbuf'] + ['u64'] * 3)
    f.br(eq(f, tag, f.c(2)), 'unsigned', [s, at, value], 'not_unsigned', [s, at, tag, value])
    s, at, value = f.block('unsigned', ['mutbuf', 'u64', 'u64'])
    f.j('write', s, at, f.call('pc_f64_from_u64', [value]), f.c(8))
    s, at, tag, value = f.block('not_unsigned', ['mutbuf'] + ['u64'] * 3)
    f.br(eq(f, tag, f.c(3)), 'signed', [s, at, value], 'write', [s, at, value, f.c(8)])
    s, at, value = f.block('signed', ['mutbuf', 'u64', 'u64'])
    f.j('write', s, at, f.call('pc_f64_from_i64', [f.cast(value, 'i64')]), f.c(8))
    s, at, value, width = f.block('write', ['mutbuf'] + ['u64'] * 3)
    f.call('_cval_store', [s, at, value, width]); f.ret(f.c(0)); error(f); out.append(f.end())

def emit_config(out):
    t = ['readbuf', 'readbuf', 'mutbuf', 'u64']
    f = F('_rq_turn_config', t); n, p, s, root = f.p
    result = f.call('_cval_struct', [n, root, f.c(8), f.c(8)])
    a = gate(f, eq(f, result, f.c(0)), f.p, t, 'fields')
    for ordinal, name in enumerate(CONFIG):
        n, p, s, root = a; node = field(f, n, p, root, ordinal, name)
        if ordinal in (4, 5):
            result = f.call('_rq_number', [n, s, node, f.c(136), f.c(3)])
            valid = eq(f, result, f.c(0))
        else:
            result = f.call('_rq_string', [n, s, node, f.c(136), f.c(int(ordinal in (0, 6, 7)))])
            valid = f.cmp('lt', result, f.c(2))
        a = gate(f, valid, a, t, 'field' + str(ordinal))
    f.ret(f.c(0)); error(f); out.append(f.end())

def emit_setting(out):
    # Adjacently tagged enum: a map, or exactly two sequence elements. Actual
    # original probes show map tags also admit {variant:null}; sequence tags
    # admit strings only. Numeric variant IDs are rejected in both positions.
    t = ['readbuf', 'readbuf', 'mutbuf'] + ['u64'] * 4
    f = F('_rq_setting', t); n, p, s, root, payload_kind, tag_at, payload_at = f.p
    result = f.call('_cval_struct', [n, root, f.c(2), f.c(2)])
    a = gate(f, eq(f, result, f.c(0)), f.p, t, 'fields')
    n, p, s, root, payload_kind, tag_at, payload_at = a
    node = field(f, n, p, root, 0, 'state'); node_tag = kind(f, n, node)
    f.br(eq(f, node_tag, f.c(5)), 'string', a + [node], 'external', a + [node, node_tag])
    a = f.block('string', t + ['u64']); n, p, s, root, payload_kind, tag_at, payload_at, node = a
    name = f.call('_rq_name', [p, rd(f, n, node, 16), rd(f, n, node, 20)])
    f.j('variant', *a[:-1], name)
    a = f.block('external', t + ['u64'] * 2); n, p, s, root, payload_kind, tag_at, payload_at, node, node_tag = a
    a = gate(f, both(f, eq(f, kind(f, n, root), f.c(7)), eq(f, node_tag, f.c(7))), a[:-1], t + ['u64'], 'single_tag')
    n, p, s, root, payload_kind, tag_at, payload_at, node = a
    a = gate(f, eq(f, rd(f, n, node, 12), f.c(1)), a, t + ['u64'], 'unit_tag')
    n, p, s, root, payload_kind, tag_at, payload_at, node = a; child = f.add(node, f.c(1))
    a = gate(f, eq(f, kind(f, n, child), f.c(0)), a[:-1] + [child], t + ['u64'], 'tag_name')
    n, p, s, root, payload_kind, tag_at, payload_at, child = a
    name = f.call('_rq_name', [p, rd(f, n, child, 24), rd(f, n, child, 28)])
    f.j('variant', *a[:-1], name)
    a = f.block('variant', t + ['u64']); n, p, s, root, payload_kind, tag_at, payload_at, name = a
    variant = f.c(SCHEMA)
    for index, text in enumerate(('not_given', 'null', 'value')):
        variant = f.sel(eq(f, name, f.c(IDS[text])), f.c(index), variant)
    a = gate(f, f.cmp('le', variant, f.c(2)), a[:-1] + [variant], t + ['u64'], 'payload')
    n, p, s, root, payload_kind, tag_at, payload_at, variant = a
    store(f, s, tag_at, variant); node = field(f, n, p, root, 1, 'value')
    f.br(eq(f, variant, f.c(2)), 'value', a + [node], 'unit', [n, node, variant])
    n, node, variant = f.block('unit', ['readbuf', 'u64', 'u64']); tag = kind(f, n, node)
    f.br(anyof(f, eq(f, tag, f.c(NONE)), eq(f, tag, f.c(0))), 'unit_done', [variant], 'bad', [])
    variant, = f.block('unit_done', ['u64']); f.ret(variant)
    a = f.block('value', t + ['u64'] * 2)
    for index in range(6):
        if index: a = f.block('dispatch' + str(index), t + ['u64'] * 2)
        n, p, s, root, payload_kind, tag_at, payload_at, variant, node = a
        f.br(eq(f, payload_kind, f.c(index)), 'kind' + str(index), [n, p, s, node, payload_at],
             'dispatch' + str(index + 1) if index < 5 else 'bad', a if index < 5 else [])
    kt = ['readbuf', 'readbuf', 'mutbuf', 'u64', 'u64']
    for index in range(6):
        n, p, s, node, at = f.block('kind' + str(index), kt)
        if index == 0:
            result = f.call('_rq_string', [n, s, node, at, f.c(0)]); valid = eq(f, result, f.c(1))
        elif index in (1, 2, 3):
            result = f.call('_rq_number', [n, s, node, at, f.c({1: 1, 2: 3, 3: 2}[index])]); valid = eq(f, result, f.c(0))
        elif index == 4:
            result = f.call('_cval_bool', [n, node, f.c(0)]); valid = f.cmp('le', result, f.c(1))
            store(f, s, at, result, 8)
        else:
            result = f.call('_rq_turn_config', [n, p, s, node]); valid = eq(f, result, f.c(0))
        f.br(valid, 'value_done', [], 'bad', [])
    f.block('value_done'); f.ret(f.c(2)); error(f); out.append(f.end())

def emit_settings(out):
    t = ['readbuf', 'readbuf', 'mutbuf', 'u64']
    f = F('_rq_service_settings', t); n, p, s, root = f.p
    status = f.call('_cval_struct', [n, root, f.c(2), f.c(2)])
    a = gate(f, eq(f, status, f.c(0)), f.p, t, 'model')
    n, p, s, root = a
    status = f.call('_rq_setting', [n, p, s, field(f, n, p, root, 0, 'model'), f.c(0), f.c(4), f.c(16)])
    a = gate(f, f.cmp('le', status, f.c(2)), a, t, 'extra')
    n, p, s, root = a; node = field(f, n, p, root, 1, 'extra')
    a = gate(f, eq(f, kind(f, n, node), f.c(7)), [s, node], ['mutbuf', 'u64'], 'publish')
    s, node = a; store(f, s, 116, node); f.ret(f.c(0)); error(f); out.append(f.end())
    f = F('_rq_llm_settings', t); n, p, s, root = f.p
    status = f.call('_cval_struct', [n, root, f.c(11), f.c(11)])
    a = gate(f, eq(f, status, f.c(0)), f.p, t, 'base')
    n, p, s, root = a; status = f.call('_rq_service_settings', [n, p, s, field(f, n, p, root, 0, 'base')])
    a = gate(f, eq(f, status, f.c(0)), a, t, 'fields')
    specs = [(0, 36, 40), (2, 76, 88), (1, 52, 64), (2, 96, 104),
             (1, 132, 136), (2, 132, 136), (2, 132, 136),
             (3, 132, 136), (4, 132, 136), (5, 132, 136)]
    for ordinal, (name, (payload_kind, tag_at, payload_at)) in enumerate(zip(LLM[1:], specs), 1):
        n, p, s, root = a; node = field(f, n, p, root, ordinal, name)
        status = f.call('_rq_setting', [n, p, s, node, f.c(payload_kind), f.c(tag_at), f.c(payload_at)])
        a = gate(f, f.cmp('le', status, f.c(2)), a + [status], t + ['u64'], 'field' + str(ordinal))
        n, p, s, root, status = a
        if ordinal >= 5:
            active = eq(f, status, f.c(2))
            if ordinal == 9: active = f.both(active, eq(f, f.call('_cval_load', [s, f.c(136)]), f.c(1)))
            mask = f.call('_cval_load', [s, f.c(120)])
            store(f, s, 120, f.bor(mask, f.sel(active, f.c(1 << (ordinal - 5)), f.c(0))))
        a = a[:-1]
    f.ret(f.c(0)); error(f); out.append(f.end())

def emit_request(out):
    t = ['readbuf', 'readbuf', 'mutbuf', 'mutbuf', 'u64']
    f = F('_rq_request', t, alloc=True); n, p, s, m, root = f.p
    status = f.call('_cval_struct', [n, root, f.c(3), f.c(7)])
    a = gate(f, eq(f, status, f.c(0)), f.p, t, 'model')
    n, p, s, m, root = a
    status = f.call('_rq_string', [n, s, field(f, n, p, root, 1, 'model'), f.c(8), f.c(0)])
    a = gate(f, eq(f, status, f.c(1)), a, t, 'settings')
    n, p, s, m, root = a; node = field(f, n, p, root, 0, 'settings')
    f.br(eq(f, node, f.c(NONE)), 'system', a, 'llm', a + [node])
    a = f.block('llm', t + ['u64']); n, p, s, m, root, node = a
    status = f.call('_rq_llm_settings', [n, p, s, node]); f.br(eq(f, status, f.c(0)), 'system', a[:-1], 'bad', [])
    a = f.block('system', t); n, p, s, m, root = a
    status = f.call('_rq_string', [n, s, field(f, n, p, root, 3, 'system_instruction'), f.c(28), f.c(1)])
    a = gate(f, f.cmp('le', status, f.c(1)), a + [status], t + ['u64'], 'system_presence')
    n, p, s, m, root, status = a; store(f, s, 24, status); a = a[:-1]
    for ordinal, name, presence, at, number_kind in [(4, 'temperature', 72, 80, 3), (5, 'max_tokens', 48, 56, 0)]:
        n, p, s, m, root = a; node = field(f, n, p, root, ordinal, name); tag = kind(f, n, node)
        f.br(anyof(f, eq(f, tag, f.c(NONE)), eq(f, tag, f.c(0))), name + '_done', a, name + '_number', a + [node])
        b = f.block(name + '_number', t + ['u64']); n, p, s, m, root, node = b
        status = f.call('_rq_number', [n, s, node, f.c(at), f.c(number_kind)])
        b = gate(f, eq(f, status, f.c(0)), b[:-1], t, name + '_present')
        n, p, s, m, root = b; store(f, s, presence, f.c(1)); f.j(name + '_done', *b)
        a = f.block(name + '_done', t)
    n, p, s, m, root = a; node = field(f, n, p, root, 6, 'extra')
    f.br(eq(f, node, f.c(NONE)), 'context', a, 'extra', a + [node])
    a = f.block('extra', t + ['u64']); n, p, s, m, root, node = a
    a = gate(f, eq(f, kind(f, n, node), f.c(7)), a, t + ['u64'], 'extra_store')
    n, p, s, m, root, node = a; store(f, s, 112, node); f.j('context', *a[:-1])
    a = f.block('context', t); n, p, s, m, root = a; node = field(f, n, p, root, 2, 'context')
    a = gate(f, f.cmp('ne', node, f.c(NONE)), a + [node], t + ['u64'], 'context_size')
    n, p, s, m, root, node = a
    status = f.call('pc_context_value_size', [n, p, f.cast(node, 'u32'), m], 'u32')
    f.br(eq(f, status, f.c(0, 'u32')), 'publish', [s, m, node], 'context_error', [status])
    status, = f.block('context_error', ['u32'])
    result = f.c(SCHEMA)
    for code, translated in [(0x80000c01, FOREST), (0x80000c02, INDEX), (0x80000c05, ALLOC), (0x80000c06, LIMIT)]:
        result = f.sel(eq(f, status, f.c(code, 'u32')), f.c(translated), result)
    f.ret(result)
    s, m, node = f.block('publish', ['mutbuf', 'mutbuf', 'u64'])
    store(f, s, 128, f.c(1)); store(f, s, 132, node)
    # Context metadata is two u32 fields followed by other counts. Preserve
    # those exact projected sizes without running Context semantic validation.
    sizes = f.call('_cval_load', [m, f.c(0)])
    store(f, s, 136, f.band(sizes, f.c(0xffffffff))); store(f, s, 140, f.shr(sizes, f.c(32)))
    f.ret(f.c(0)); error(f); out.append(f.end())

def emit_public(out):
    t = ['readbuf', 'readbuf', 'u32', 'mutbuf', 'mutbuf']
    f = F('pc_completion_request_value_extract', t, 'u32', alloc=True); n, p, root, fields, metadata = f.p
    status = f.call('pc_value_forest_validate', [n, p], 'u32')
    f.br(eq(f, status, f.c(0, 'u32')), 'index', f.p, 'return', [f.c(FOREST, 'u32')])
    a = f.block('index', t); n, p, root, fields, metadata = a
    f.br(f.cmp('lt', f.cast(root, 'u64'), f.div(length(f, n), f.c(48))), 'allocate', a, 'return', [f.c(INDEX, 'u32')])
    a = f.block('allocate', t); stage, sok = alloc(f, f.c(144, 'usize')); context, cok = alloc(f, f.c(32, 'usize'))
    f.br(f.both(sok, cok), 'schema', a + [stage, context], 'cleanup', [stage, context, f.c(ALLOC, 'u32')])
    ot = t + ['buffer', 'buffer']
    a = f.block('schema', ot); n, p, root, fields, metadata, stage, context = a
    s, m = loan(f, stage, True), loan(f, context, True)
    f.op('buffer.fill', [s, f.c(0, 'u8')]); f.op('buffer.fill', [m, f.c(0, 'u8')])
    store(f, s, 0, f.c(1)); store(f, s, 112, f.c(0xffffffff)); store(f, s, 116, f.c(0xffffffff))
    status = f.call('_rq_request', [n, p, s, m, f.cast(root, 'u64')]); end(f, s, m)
    f.br(eq(f, status, f.c(0)), 'capacity', a, 'cleanup', [stage, context, f.cast(status, 'u32')])
    a = f.block('capacity', ot); n, p, root, fields, metadata, stage, context = a
    enough = both(f, f.cmp('ge', length(f, fields), f.c(128)), f.cmp('ge', length(f, metadata), f.c(16)))
    f.br(enough, 'publish', a, 'cleanup', [stage, context, f.c(SMALL, 'u32')])
    a = f.block('publish', ot); n, p, root, fields, metadata, stage, context = a; s = loan(f, stage)
    f.op('buffer.copy_range', [fields, s, f.c(0, 'usize'), f.c(0, 'usize'), f.c(128, 'usize')])
    f.op('buffer.copy_range', [metadata, s, f.c(0, 'usize'), f.c(128, 'usize'), f.c(16, 'usize')]); end(f, s)
    f.j('cleanup', stage, context, f.c(0, 'u32'))
    stage, context, status = f.block('cleanup', ['buffer', 'buffer', 'u32'])
    clear(f, stage); clear(f, context); f.ret(status)
    status, = f.block('return', ['u32']); f.ret(status); out.append(f.end())

def render():
    out = ['hia-asm.v1 hepta.hia.program.v8 pipecat_completion_request_value\n']
    emit_fields(out); emit_primitives(out); emit_config(out); emit_setting(out)
    emit_settings(out); emit_request(out); emit_public(out)
    return '\n'.join(out)

def main():
    parser = argparse.ArgumentParser(); parser.add_argument('--check', action='store_true'); args = parser.parse_args()
    abi = dict(schema='pipecat.hia.abi.v1', dependencies=['services/context_value', 'numeric/float64_ops'],
               borrowed_exports=[dict(name='pc_completion_request_value_extract', max_extent=MAX)])
    for path, value in [(HERE / 'completion_request_value.hia', render()),
                        (HERE / 'completion_request_value.abi.json', json.dumps(abi, indent=2) + '\n')]:
        if args.check:
            if not path.is_file() or path.read_text() != value:
                raise SystemExit('generated source differs: ' + str(path))
        else: path.write_text(value)

if __name__ == '__main__': main()
