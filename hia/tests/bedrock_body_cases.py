"""Independent original Bedrock prepare inputs; this module has no expectations.

The Rust bridge fills sparse settings from original LlmSettings::default().
All policy and conversion belong to the unchanged full original Bedrock crate.
Requests remain under 1 MiB; original media limits above this borrowed profile
are a separate scope. URI strings are deliberately never parsed in Python.
"""
from __future__ import annotations
import base64, copy, hashlib, itertools, json, random, struct

MAX = 1 << 20
MODEL = 'us.amazon.nova-lite-v1:0'
ROLES = ('system', 'developer', 'user', 'assistant', 'tool')
MIMES = (
    'image/png', 'image/jpeg', 'image/gif', 'image/webp', 'video/x-flv',
    'video/x-matroska', 'video/quicktime', 'video/mpeg', 'video/mp4',
    'video/3gpp', 'video/webm', 'video/x-ms-wmv', 'application/pdf', 'text/csv',
    'application/msword',
    'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
    'application/vnd.ms-excel',
    'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    'text/html', 'text/plain', 'text/markdown',
)

def setting(value): return dict(state='value', value=value)

def message(role='user', content='Hello', **fields):
    value = dict(role=role, content=content)
    if role == 'tool': value['tool_call_id'] = 'call-1'
    value.update(fields)
    return value

def file_part(data='aGk=', mime='application/pdf', filename='notes.pdf'):
    return dict(type='file', data=data, mime_type=mime, filename=filename)

def call(identifier='call-1', name='lookup', arguments=None):
    return dict(id=identifier, name=name, arguments={} if arguments is None else arguments)

def tool(name='lookup', parameters=None):
    return dict(name=name, description='Look up a value', parameters={} if parameters is None else parameters)

def base():
    return dict(request=dict(model=MODEL, context=dict(messages=[message()])), streaming=True)

def wire(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      allow_nan=False, separators=(',', ':')).encode()

def input_digest(rows):
    result = hashlib.sha256()
    for label, case in rows:
        for raw in (label.encode(), wire(case)):
            result.update(struct.pack('<Q', len(raw))); result.update(raw)
    return result.hexdigest()

def cases():
    rows = []
    def add(label, request=None, streaming=True, **case_fields):
        value = base()
        if request is not None: value['request'].update(copy.deepcopy(request))
        value.update(copy.deepcopy(case_fields)); value['streaming'] = streaming
        rows.append((f'{label}/{len(rows)}', value))
    def context(label, messages, streaming=True, **fields):
        add(label, dict(context=dict(messages=messages, **fields)), streaming)
    for streaming in (False, True):
        add('default', streaming=streaming)
        for messages in ([], [message('system')], [message('developer')],
                         [message('assistant')], [message('tool')]):
            context('conversation-presence', messages, streaming)
        for size in (1, 2, 3):
            for roles in itertools.product(ROLES, repeat=size):
                context('role-merge-' + '-'.join(roles),
                        [message(role, f'part {index}') for index, role in enumerate(roles)], streaming)
        for role in ROLES:
            for content in (None, '', [], [dict(type='text', text='')], 'a\x00b\n😀'):
                context('empty-and-text-' + role, [message(role, content)], streaming)
    systems = [None, '', 'explicit system', '   ', '中文\n😀']
    parts = [None, '', 'context system', [], [dict(type='text', text='a'), dict(type='text', text='b')],
             [dict(type='text', text=''), dict(type='text', text='b')],
             [file_part()], [dict(type='refusal', text='no')],
             [dict(type='bedrock_reasoning', text='r', signature='s')]]
    for leading, explicit, has_tail in itertools.product(parts, systems, (False, True)):
        messages = [message('system', leading)] + ([message()] if has_tail else [])
        add('system-extraction', dict(context=dict(messages=messages), system_instruction=explicit))
    for state in (dict(state='not_given'), dict(state='null'), setting(''), setting('override')):
        for explicit in systems:
            add('system-setting', dict(system_instruction=explicit,
                settings=dict(system_instruction=state),
                context=dict(messages=[message('system', 'context'), message('assistant', 'prefill')])))
    models = [MODEL, 'claude', 'Claude', 'claude-new', 'prefix-claude-sonnet-4-6',
              'claude-2', 'claude-instant', 'claude-3', 'claude-opus-4-0',
              'claude-opus-4-1', 'claude-sonnet-4-0', 'claude-sonnet-4-5',
              'claude-haiku-4-5', 'claude-sonnet-4-50', 'notclaude', 'x/claude//new']
    for model, tail, streaming in itertools.product(models, ('assistant', 'user', 'tool'), (False, True)):
        add('trailing-user', dict(model=model, context=dict(messages=[message('user'), message(tail)])), streaming)
    for mime, kind, streaming in itertools.product(MIMES + ('audio/wav', '', 'IMAGE/PNG', 'image/jpg'),
                                                   ('file', 'inline_data'), (False, True)):
        part = file_part(mime=mime)
        if kind == 'inline_data': part.pop('filename'); part['type'] = kind
        context('mime-' + mime + '-' + kind, [message(content=[dict(type='text', text='read'), part])], streaming)
    names = [None, '', '.', '...', 'a.pdf', 'movie.mpg', 'MOVIE.MPG', 'movie.MpG', 'movie.mpg ',
             'é notes... (v1).pdf', '汉字😀', 'a\tb\nc\rd\ve\ff',
             '\u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000',
             'A-Z a-z 0129-()[]', 'a_!@#$%^&*{}:/\\?.pdf', 'a\x00b\x1fc',
             'zero\u200bwidth\ufeffmark', 'a' * 4096]
    for name, mime in itertools.product(names, ('application/pdf', 'video/mpeg')):
        context('document-name-and-video-extension', [message(content=[file_part(filename=name, mime=mime)])])
    uris = [
        's3://bucket', 's3://bucket/', 's3://bucket/key', 's3://BUCKET/key',
        's3://bucket/a/b/../c', 's3://bucket//key', 's3://bucket/a%20b',
        's3://bucket/a b', 's3://bucket/中文😀', 's3://bücket/key',
        's3://', 's3:///', 's3:///key', 's3://?x', 's3://#x', 's3://bucket?x',
        's3://bucket?', 's3://bucket#x', 's3://bucket#', 's3://bucket/a?b#c',
        's3://user@bucket/key', 's3://user:pass@bucket/key', 's3://:pass@bucket/key',
        's3://@bucket/key', 's3://:@bucket/key', 's3://%40@bucket/key',
        's3://user%40x@bucket/key', 's3://bucket:0/key', 's3://bucket:65535/key',
        's3://bucket:65536/key', 's3://bucket:/key', 's3://bucket:abc/key',
        's3://127.0.0.1/key', 's3://[::1]/key', 's3://[2001:db8::1]:80/key',
        's3://[::ffff:192.0.2.1]/key', 's3://[bad]/key', 's3://[]/key',
        's3://[::1/key', 's3://bucket\\key', 's3://bucket\\@other/key',
        's3://bucket%2fother/key', 's3://bucket%40other/key', 's3://bucket%00/key',
        's3://bucket/%', 's3://bucket/%GG', 's3://bucket/%00',
        's3://bucket/\tkey', 's3://bucket/\nkey', 's3://bucket/\rkey',
        's3://bucket/\x00key', 's3://bucket/key ', 's3:// bucket/key',
        's3://bucket\t/key', 's3://bucket\n/key', 's3://bucket\r/key',
        's3://./key', 's3://../key', 's3://a..b/key', 's3://-/key',
        's3://_bucket/key', 's3://bucket./key', 's3://☃/key',
        's3:/bucket/key', 'S3://bucket/key', ' s3://bucket/key', 's3:bucket/key',
        'https://bucket/key', 's3://bucket/%3Fq%23f', 's3://bucket/a;b',
    ]
    for uri, mime in itertools.product(uris, ('image/png', 'application/pdf', 'video/mp4')):
        context('s3-uri', [message(content=[file_part(data=uri, mime=mime)])])
    payloads = ['', 'Zg==', 'Zg', 'Zg=', 'Zg===', 'Zg====', 'Zh==', 'Zm8=', 'Zm8',
                'Zm9=', 'Zm9v', 'Zm9v=', 'A', 'AA', 'AAA', 'AAAA', 'AA==', 'AAA=',
                'AB==', 'AAB=', 'AA=A', '=AAA', '====', 'AA==AA==',
                ' aGk=', 'aGk= ', 'aG\tk=', 'aGk=\n', 'aGk=\r\n',
                '-_8=', '+/8=', 'AA\x00=', 'é', '😀', 'aGk=',
                base64.b64encode(bytes(range(256))).decode(),
                base64.b64encode(b'x' * 65536).decode()]
    for payload, mime in itertools.product(payloads, ('image/png', 'application/pdf')):
        context('base64', [message(content=[file_part(data=payload, mime=mime)])])
    image_urls = ['data:image/png;base64,aGk=', 'data:image/jpeg;base64,+/8=',
                  'data:image/png;base64,', 'data:image/png;base64,AA==',
                  'data:image/png;base64,AB==', 'data:image/jpg;base64,aGk=',
                  'data:image/png,abc', 'data:text/plain;base64,aGk=',
                  'data:IMAGE/PNG;base64,aGk=', 'data:image/png;BASE64,aGk=',
                  'data:image/png;charset=utf-8;base64,aGk=', 'data:image/png;base64;base64,aGk=',
                  'data:image/png;base64,aGk=,extra', 'data:image/png;base64',
                  'DATA:image/png;base64,aGk=', 'https://example.invalid/image.png',
                  'data:image/png;base64,s3://bucket/key', 'data:image/png;base64,s3://bucket?x']
    for image_url, kind, role in itertools.product(image_urls, ('image_url', 'image_url_detailed'), ('user', 'assistant')):
        part = dict(type=kind, url=image_url)
        if kind == 'image_url_detailed': part['detail'] = 'ignored-detail'
        context('image-url', [message(role, [part])])
    representatives = [dict(type='text', text='first'), file_part(mime='image/png'),
                       file_part(mime='application/pdf'), file_part(mime='video/mp4')]
    for parts in itertools.permutations(representatives):
        context('media-order', [message(content=list(parts))])
        context('media-order-repeated-image', [message(content=list(parts) + [file_part(mime='image/png')])])
    for role, mime in itertools.product(ROLES, MIMES):
        context('media-role', [message(role, [file_part(mime=mime)])])

    # More independent groups are added below, before validating the corpus.
    return _remaining(rows, add, context, models, systems, payloads)

def _remaining(rows, add, context, models, systems, payloads):
    result_texts = ['', 'plain', '{}', '{"z":1,"a":[true,null,-0.0,1.0]}',
                    '{"a":1,"a":2}', '{"a":1,"\\u0061":2}',
                    ' { "x" : "é😀" }\n', '[]', '[{}]', 'null', 'true', '1', '-0.0',
                    '"text"', '{bad}', '{"x":1e400}', '{"x":"\\ud800"}',
                    '{"x":18446744073709551615}', '{"x":18446744073709551616}',
                    '{"x":-9223372036854775808}', '{"x":-9223372036854775809}',
                    '{"x":1e-320}', '{"x":2.2250738585072014e-308}',
                    '{"x":5e-324}', '{"x":0e999}', '{"a":0} trailing',
                    '{"x":"\\u0000","q":"line\\nquote\\\""}']
    for depth in (1, 16, 63, 64, 126, 127, 128, 129, 256):
        result_texts.append('{"x":' + '[' * depth + '0' + ']' * depth + '}')
    for result, streaming in itertools.product(result_texts, (False, True)):
        context('tool-result-json', [message('assistant', None, tool_calls=[call()]), message('tool', result)], streaming)
    for content in (None, [], [dict(type='text', text='x')], [file_part()],
                    [file_part(data='bad')], [dict(type='thinking', text='t', signature=None)]):
        context('tool-result-content', [message('tool', content)])
    for role, identifier in itertools.product(ROLES, (None, '', 'id')):
        context('tool-result-id', [message(role, '{}', tool_call_id=identifier)])
    choices = [None, 'auto', 'none', 'required', {'function': 'lookup'}, {'function': 'missing'}]
    definitions = [None, [], [tool()], [tool(), tool('second')], [tool(), tool()],
                   [tool('')], [tool(parameters=[])], [tool('no_operation')]]
    for tools, choice, history, streaming in itertools.product(definitions, choices, (False, True), (False, True)):
        messages = [message()]
        if history:
            messages += [message('assistant', None, tool_calls=[call()]), message('tool', '{"ok":true}')]
        add('tools-choice-noop', dict(context=dict(messages=messages, tools=tools, tool_choice=choice),
            system_instruction='sys', extra=dict(enable_prompt_caching=True, latency='optimized')), streaming)
    arguments = [{}, {'type': 'object', 'properties': {}, 'required': []},
                 {'n': [0, 1, 1.0, -0.0, -1, 2**64-1, -(2**63), 1e-320], 's': 'é😀\x00'},
                 {'a': {'nested': [False, None, {'z': 'x'}]}}]
    for arg, streaming in itertools.product(arguments, (False, True)):
        context('argument-value', [message('assistant', '', tool_calls=[call(arguments=arg)])], streaming,
                tools=[tool(parameters=arg)], tool_choice={'function':'lookup'})
    for first, second in itertools.product(arguments + [[], None, 'x', 0], repeat=2):
        calls = [dict(id='first', name='lookup', arguments=first), dict(id='second', name='lookup', arguments=second)]
        context('calls-object-validation', [message('assistant', None, tool_calls=calls)])
    for calls in ([call(''), call()], [call(name='')], [call(), call()], [call('i1'), call('i2')]):
        for role in ROLES:
            context('calls-role-and-identity', [message(role, 'text', tool_calls=calls)])
    native_parts = [dict(type='bedrock_reasoning', text='', signature=None),
                    dict(type='bedrock_reasoning', text='thought\n😀', signature='opaque\x00signature'),
                    dict(type='bedrock_reasoning', text='t', signature=''),
                    dict(type='bedrock_redacted', data=[0, 255, 128]),
                    dict(type='bedrock_redacted', data=[]),
                    dict(type='thinking', text='foreign', signature=None),
                    dict(type='thinking', text='foreign', signature=''),
                    dict(type='refusal', text='no'),
                    dict(type='input_audio', data='aGk=', format='wav'),
                    dict(type='gemini_text', text='x', thought=False, signature=None),
                    dict(type='gemini_text', text='x', thought=True, signature='s', incomplete=True),
                    dict(type='gemini_tool_metadata', tool_call_id='call-1', signature='s')]
    for part, role in itertools.product(native_parts, ROLES):
        context('reasoning-and-foreign', [message(role, [part])])
    for size in (1, 255, 256, 257, 4096, 65535, 65536):
        context('redacted-boundary', [message('assistant', [dict(type='bedrock_redacted', data=[index % 256 for index in range(size)])])])
    for size in (0, 1, 65535, 65536, 65537):
        context('signature-boundary', [message('assistant', [dict(type='bedrock_reasoning', text='t', signature='s' * size)])])
    extras = [None, [], '', 0, False, True, {}, {'x': [1, -0.0, None]},
              ['END'], ['', 'END'], ['END', 'END'], 'standard', 'optimized', 'high', 'xhigh', 'max']
    for key in ('stop_sequences', 'latency', 'effort', 'enable_prompt_caching',
                'additional_model_request_fields', 'unknown', 'messages', 'toolConfig'):
        for value in extras:
            for streaming in (False, True):
                add('extra-shape-' + key, dict(extra={key: value}), streaming)
        for request_value, settings_value in ((False, None), ('bad', None), ('standard', 'optimized'),
                                              ({'a': 1}, {'b': 2}), (None, False)):
            add('extra-override-' + key, dict(extra={key: request_value},
                settings=dict(base=dict(extra={key: settings_value}))))
    for enabled, latency, effort, streaming in itertools.product((False, True), (None, 'standard', 'optimized'),
                                                               (None, 'low', 'max'), (False, True)):
        add('cache-and-streaming', dict(system_instruction='sys', context=dict(messages=[message()], tools=[tool()]),
            extra=dict(enable_prompt_caching=enabled, latency=latency, effort=effort,
                       additional_model_request_fields={'z': [1, -0.0, 1.0, None], 'a': 'é'})), streaming)
    # Compound failures expose original Context -> Settings -> MIME/source ->
    # content role -> forced tool ordering. No expected error is copied here.
    invalid_contexts = [dict(messages=[message('tool', 'x', tool_call_id=None)]),
                        dict(messages=[message('user', 'x', tool_calls=[call()])]),
                        dict(messages=[message('assistant', None, tool_calls=[call(), call()])]),
                        dict(messages=[message()], tools=[tool(), tool()]),
                        dict(messages=[message('user', [dict(type='bedrock_reasoning', text='x', signature=None)])])]
    invalid_settings = [dict(model=''), dict(model='bad model'), dict(max_tokens=0), dict(temperature=1.1),
                        dict(settings=dict(base=dict(model=dict(state='null')))),
                        dict(settings=dict(top_k=setting(1))), dict(extra=dict(latency='bad')),
                        dict(extra=dict(stop_sequences=1)), dict(extra=dict(unknown=True))]
    for bad_context, bad_settings in itertools.product(invalid_contexts, invalid_settings):
        add('priority-context-settings', dict(**bad_settings, context=bad_context))
    bad_parts = [file_part(data='bad', mime='unknown'), file_part(data='bad'),
                 file_part(data='s3://bucket?bad'), file_part(),
                 dict(type='image_url', url='https://example.invalid/a'),
                 dict(type='thinking', text='foreign', signature=None)]
    for bad_part, bad_settings, role in itertools.product(bad_parts, invalid_settings, ('user', 'assistant')):
        add('priority-settings-content', dict(**bad_settings, context=dict(messages=[message(role, [bad_part])],
            tools=[tool()], tool_choice={'function':'missing'})))
    for first, second in itertools.permutations(bad_parts, 2):
        context('priority-content-order', [message('assistant', [first, second])], tools=[tool()], tool_choice={'function':'missing'})
    for key, bits in itertools.product(('request_temperature_bits', 'settings_temperature_bits', 'settings_top_p_bits'),
                                      (0, 1, 0x8000000000000000, 0x3fe0000000000000, 0x3ff0000000000000,
                                       0x3ff0000000000001, 0xbff0000000000000, 0x7ff0000000000000,
                                       0xfff0000000000000, 0x7ff8000000000001)):
        add('sampling-bits', **{key: bits})
        add('sampling-bits-context-priority', dict(context=invalid_contexts[0]), **{key: bits})
    # A few legal serde from_value forms exercise the call boundary. The root
    # CompletionRequest schema suite owns broad admission-error coverage.
    for value in ([[['user', 'sequence', [], None, None]], None, None],
                  dict(messages=[dict(role={'user': None}, content='external role')]),
                  dict(messages=[['assistant', None, [['i', 'lookup', {}]], None, None]],
                       tools=[['lookup', 'desc', {}]], tool_choice={'function':'lookup'})):
        add('from-value-forms', dict(context=value))
    rng = random.Random(0x424544524f434b)
    for index in range(512):
        messages = []
        for position in range(rng.randrange(1, 7)):
            role = rng.choice(ROLES)
            contents = [None, '', 'text\n😀', [dict(type='text', text='')],
                        [file_part(data=rng.choice(payloads[:20]), mime=rng.choice(MIMES))],
                        [copy.deepcopy(rng.choice(native_parts))]]
            messages.append(message(role, copy.deepcopy(rng.choice(contents))))
        add('seeded-combination-' + str(index), dict(model=rng.choice(models),
            context=dict(messages=messages, tools=copy.deepcopy(rng.choice(definitions)),
                         tool_choice=copy.deepcopy(rng.choice(choices))),
            system_instruction=rng.choice(systems),
            extra=dict(enable_prompt_caching=rng.choice((None, True, False)),
                       additional_model_request_fields={'seed': index, 'n': [-0.0, 1.0, 2**64-1]})),
            rng.choice((False, True)))
    if len({label for label, _ in rows}) != len(rows):
        raise ValueError('duplicate original request labels')
    if any(len(wire(case)) > MAX for _, case in rows):
        raise ValueError('original request corpus exceeds 1 MiB transport profile')
    return rows
