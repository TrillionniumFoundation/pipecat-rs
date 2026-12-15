"""Independent test inputs and typed ABI packing, never production policy."""
from __future__ import annotations
import copy
import random
import struct
from value_forest_fixture import Forest, NONE

ERRORS = dict(zip(range(0x80000b10, 0x80000b1c), [
    'invalid request: Bedrock model cannot be null',
    'invalid request: invalid Bedrock model identifier',
    'invalid request: invalid Bedrock max_tokens',
    'invalid request: Bedrock sampling values must be between zero and one',
    'unsupported provider feature: Bedrock setting requires a model-specific field or turn gate',
    'invalid request: stop_sequences must be an array',
    'invalid request: invalid stop_sequences',
    'invalid request: invalid Bedrock latency',
    'invalid request: invalid Bedrock effort',
    'invalid request: prompt caching must be boolean',
    'invalid request: additional model fields must be an object',
    'unsupported provider feature: unknown Bedrock setting',
]))


def bits(value): return struct.unpack('<Q', struct.pack('<d', value))[0]
def setting(value): return {'state': 'value', 'value': value}
def base(): return {'request': {'model': 'us.amazon.nova-lite-v1:0', 'context': {'messages': []}}}
def state(obj, key):
    entry = obj.get(key, {'state': 'not_given'})
    return {'not_given': 0, 'null': 1, 'value': 2}[entry['state']], entry.get('value')


def pack(case):
    request = case['request']; settings = request.get('settings', {}); base_settings = settings.get('base', {})
    forest = Forest(); fields = bytearray(128)
    def put(off, value, width=4): struct.pack_into('<I' if width == 4 else '<Q', fields, off, value)
    def text(off, value):
        at, length = forest.pool.add(value); put(off, at); put(off + 4, length)
    put(0, 1); text(8, request['model'])
    st, value = state(base_settings, 'model'); put(4, st)
    if st == 2: text(16, value)
    value = request.get('system_instruction')
    if value is not None: put(24, 1); text(28, value)
    st, value = state(settings, 'system_instruction'); put(36, st)
    if st == 2: text(40, value)
    value = request.get('max_tokens')
    if value is not None: put(48, 1); put(56, value)
    st, value = state(settings, 'max_tokens'); put(52, st)
    if st == 2: put(64, value, 8)
    value = request.get('temperature')
    if 'request_temperature_bits' in case: put(72, 1); put(80, case['request_temperature_bits'], 8)
    elif value is not None: put(72, 1); put(80, bits(value), 8)
    st, value = state(settings, 'temperature')
    if 'settings_temperature_bits' in case: st, value = 2, case['settings_temperature_bits']
    elif st == 2: value = bits(value)
    put(76, st)
    if st == 2: put(88, value, 8)
    st, value = state(settings, 'top_p')
    if 'settings_top_p_bits' in case: st, value = 2, case['settings_top_p_bits']
    elif st == 2: value = bits(value)
    put(96, st)
    if st == 2: put(104, value, 8)
    for off, source in [(112, request), (116, base_settings)]:
        put(off, forest.add(source['extra']) if 'extra' in source else NONE)
    unsupported = 0
    for index, key in enumerate(['top_k', 'frequency_penalty', 'presence_penalty', 'seed', 'filter_incomplete_user_turns', 'user_turn_completion_config']):
        st, value = state(settings, key)
        if st == 2 and (index != 4 or value is True): unsupported |= 1 << index
    put(120, unsupported)
    nodes, pool = forest.wire()
    return bytes(fields), nodes, pool


def forest_value(nodes, pool, index):
    row = struct.unpack_from('<8I2Q', nodes, index * 48)
    tag, parent, end, count, at, length, key, keylen, value, reserved = row
    if tag == 0: return None
    if tag == 1: return bool(value)
    if tag == 2: return value
    if tag == 3: return value - (1 << 64)
    if tag == 4: return struct.unpack('<d', struct.pack('<Q', value))[0]
    if tag == 5: return pool[at:at + length].decode()
    children = []; i = index + 1
    while i < end:
        r = struct.unpack_from('<8I2Q', nodes, i * 48)
        children.append((pool[r[6]:r[6]+r[7]].decode(), forest_value(nodes, pool, i)))
        i = r[2]
    return dict(children) if tag == 7 else [v for k, v in children]


def unpack(output, nodes, pool):
    get = lambda off: struct.unpack_from('<I', output, off)[0]
    wide = lambda off: struct.unpack_from('<Q', output, off)[0]
    text = lambda off: pool[get(off):get(off) + get(off + 4)].decode()
    flags = get(4)
    return dict(ok=True, model=text(8), system_instruction=text(16) if flags & 1 else None,
                max_tokens=wide(24) if flags & 2 else None,
                temperature_bits=wide(32) if flags & 4 else None,
                top_p_bits=wide(40) if flags & 8 else None,
                stop_sequences=forest_value(nodes, pool, get(48)) if flags & 64 else None,
                latency=[None, 'standard', 'optimized'][get(56)],
                effort=[None, 'low', 'medium', 'high', 'xhigh', 'max'][get(60)],
                prompt_caching=bool(flags & 16),
                additional=forest_value(nodes, pool, get(52)) if get(52) != NONE else {},
                inject_trailing_user=bool(flags & 32))


def cases():
    out = []
    def add(label, request=None, **options):
        c = base(); c['label'] = label
        if request: c['request'].update(copy.deepcopy(request))
        c.update(options); out.append(c); return c
    add('default')
    models = ['', '.', '..', '...', '/.', '/..', './a', 'a/./b', 'a/../b', 'a//b', '/a/', ':',
              'a' * 2048, 'a' * 2049, '中', 'x y', 'claude', 'claude-4', 'anthropic.claude-opus-4-6',
              'claude-2', 'claude-instant', 'claude-3', 'claude-opus-4-0', 'claude-opus-4-1',
              'claude-sonnet-4-0', 'claude-sonnet-4-5', 'claude-haiku-4-5', 'Claude', 'claud',
              'claude-3-7claude-5', 'xclaudey', 'claude//claude-3']
    models += ['a' + chr(i) + 'b' for i in range(128)]
    for i, value in enumerate(models):
        add('model-' + str(i), {'model': value})
        add('setting-model-' + str(i), {'model': '..', 'settings': {'base': {'model': setting(value)}}})
    for st in ['not_given', 'null']:
        for model in ['valid', '..']:
            add('model-state-' + st + model, {'model': model, 'settings': {'base': {'model': {'state': st}}}})
    for fallback in [None, '', 'hello', '\x00中😀']:
        for st in ['not_given', 'null', 'value']:
            for value in ['', 'replacement', '\x00中😀']:
                s = {'state': st}
                if st == 'value': s['value'] = value
                add('system-option', {'system_instruction': fallback, 'settings': {'system_instruction': s}})
    for fallback in [None, 0, 1, 0xffffffff]:
        for st in ['not_given', 'null', 'value']:
            for value in [0, 1, 0xffffffff, 1 << 32, (1 << 64) - 1]:
                s = {'state': st}
                if st == 'value': s['value'] = value
                add('max-option', {'max_tokens': fallback, 'settings': {'max_tokens': s}})
    samples = [0, 1, 0x000fffffffffffff, 0x0010000000000000, bits(.5), bits(1)-1, bits(1), bits(1)+1,
               bits(-0.), bits(-0.)+1, bits(-.5), bits(-1), bits(float('inf')), bits(float('-inf')),
               0x7ff0000000000001, 0x7ff8000000000000, 0xffffffffffffffff]
    rng = random.Random(0x424544534554)
    samples += [rng.getrandbits(64) for _ in range(768)]
    for i, value in enumerate(samples):
        for key in ['request_temperature_bits', 'settings_temperature_bits', 'settings_top_p_bits']:
            add('sample-' + key + '-' + str(i), **{key: value})
    for bits_value in samples[:17]:
        for st in ['not_given', 'null', 'value']:
            s = {'state': st}
            if st == 'value': s['value'] = .5
            add('temperature-fallback-order', {'settings': {'temperature': s}}, request_temperature_bits=bits_value)
    for key, value in [('top_k', 1), ('frequency_penalty', .5), ('presence_penalty', .5), ('seed', -1),
                       ('filter_incomplete_user_turns', True), ('filter_incomplete_user_turns', False),
                       ('user_turn_completion_config', {'instructions': None, 'complete_marker': '●',
                           'incomplete_short_marker': '◐', 'incomplete_long_marker': '○',
                           'incomplete_short_timeout': 5.0, 'incomplete_long_timeout': 10.0,
                           'incomplete_short_prompt': None, 'incomplete_long_prompt': None})]:
        for st in ['not_given', 'null', 'value']:
            s = {'state': st}
            if st == 'value': s['value'] = value
            add('unsupported-' + key + '-' + st, {'settings': {key: s}})
    extra_values = {
        'stop_sequences': [None, [], ['x'], ['é', '\x00'], '', 0, {}, [None], [''], ['x' * 1024], ['x' * 1025], ['x'] * 8192, ['x'] * 8193],
        'latency': [None, 'standard', 'optimized', '', 'Standard', 0, True, [], {}],
        'effort': [None, 'low', 'medium', 'high', 'xhigh', 'max', '', 'MAX', 1, True, [], {}],
        'enable_prompt_caching': [None, False, True, 0, 1, '', 'true', [], {}],
        'additional_model_request_fields': [None, {}, {'x': [1, True, None, '中', {'y': -0.0}]}, [], 1, False, 'x'],
        'unknown': [None, False, True, 0, '', {}, []],
        '': [None, 0], '💡': [None, 0],
    }
    for key, values in extra_values.items():
        for index, value in enumerate(values):
            add('extra-' + key + '-' + str(index), {'extra': {key: value}})
            add('extra-override-' + key + '-' + str(index), {'extra': {key: 'invalid'}, 'settings': {'base': {'extra': {key: value}}}})
            add('extra-null-override-' + key + '-' + str(index), {'extra': {key: value}, 'settings': {'base': {'extra': {key: None}}}})
    for _ in range(256):
        a = {key: copy.deepcopy(rng.choice(extra_values[key])) for key in rng.sample(list(extra_values), rng.randrange(1, 5))}
        b = {key: copy.deepcopy(rng.choice(extra_values[key])) for key in rng.sample(list(extra_values), rng.randrange(5))}
        add('merged-order', {'extra': a, 'settings': {'base': {'extra': b}}})
    add('all-settings', {'model': 'claude-5', 'max_tokens': 123, 'system_instruction': 'system', 'temperature': .5,
                        'settings': {'top_p': setting(1.), 'base': {'extra': {'effort': 'max', 'latency': 'optimized',
                          'stop_sequences': ['stop', '结束'], 'enable_prompt_caching': True, 'additional_model_request_fields': {'thinking': {'budget': 512}}}}}})
    for request in [
        {'model': '..', 'max_tokens': 0, 'temperature': -1., 'extra': {'unknown': 1}},
        {'max_tokens': 0, 'temperature': -1., 'extra': {'unknown': 1}},
        {'temperature': -1., 'settings': {'top_k': setting(0)}, 'extra': {'unknown': 1}},
        {'settings': {'top_k': setting(0)}, 'extra': {'effort': 'bad'}},
        {'extra': {'unknown': 1, 'stop_sequences': {}, 'latency': 'bad'}},
        {'extra': {'additional_model_request_fields': [], 'effort': 'bad'}},
    ]: add('first-error', request)
    return out
