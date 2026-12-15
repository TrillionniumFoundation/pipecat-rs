"""Byte responses for the unchanged original Client.converse over loopback HTTP.

No function in this file predicts the returned text or error. Fragments describe
test HTTP writes; TCP/HTTP library chunk boundaries are not asserted to match.
"""
from __future__ import annotations
import base64, hashlib, itertools, json, random

MAX = 1 << 20


def encode(value): return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode()


def response(parts): return encode(dict(output=dict(message=dict(content=parts))))


def case(raw, *, max_response=MAX, max_output=MAX, framing='length', split=0,
         status=200, content_type='application/json', declared_length=None):
    value = dict(body=base64.b64encode(raw).decode(), max_response=max_response,
                 max_output=max_output, framing=framing, split=split, status=status,
                 content_type=content_type)
    if declared_length is not None: value['declared_length'] = declared_length
    return value


def payload(value): return base64.b64decode(value['body'], validate=True)


def cases():
    rows = []
    def add(label, raw, **kwargs): rows.append((label + '/' + str(len(rows)), case(raw, **kwargs)))
    shapes = [None, False, True, 0, -1, 1.0, '', 'x', [], {}, [None], {'text': 'outer'}]
    for value in shapes:
        add('root', encode(value))
        add('output', encode(dict(output=value)))
        add('message', encode(dict(output=dict(message=value))))
        add('content', encode(dict(output=dict(message=dict(content=value)))))
    content = [[], [None], [False, True, 0, -1, 'scalar', [], {}], [{'text': ''}],
               [{'text': ''}, {'text': 'first'}, {'text': 'second'}],
               [{'image': {'data': 'ignored'}}, {'text': None}, {'text': 4}, {'text': 'chosen'}],
               [{'text': 'oversized first'}, {'text': 'x'}], [{'text': 'x'}, {'text': 'oversized later'}]]
    for parts in content:
        raw = response(parts)
        for framing, split in itertools.product(('length', 'chunked', 'eof'), (0, 1, 3, 17)):
            add('fragmentation', raw, framing=framing, split=split, max_output=8)
    for text in ['', ' ', '\n', '\x00', 'é', '中', '😀', 'a\x00b', 'quoted " and \\', '\r\n\t']:
        raw = response([{'text': ''}, {'text': text}, {'text': 'later'}])
        for maximum in sorted({0, 1, len(text.encode()), len(text.encode()) + 1, (1 << 64) - 1}):
            add('byte-limit', raw, max_output=maximum)
    duplicates = [
        b'{"output":null,"output":{"message":{"content":[{"text":"last"}]}}}',
        b'{"output":{"message":{"content":[{"text":"first"}]}},"output":null}',
        b'{"output":{"message":{"content":null,"content":[{"text":"last"}]}}}',
        b'{"output":{"message":{"content":[{"text":"first","text":"last"}]}}}',
        b'{"output":{"message":{"content":[{"text":"first","te\\u0078t":"last"}]}}}',
        b'{"output":{"message":{"content":[{"te\\u0078t":"first","text":""},{"text":"later"}]}}}',
        b'{"outp\\u0075t":{"message":{"content":[{"text":"escaped"}]}}}',
        b'{"output":{"message":{"content":[{"text":1e9999,"text":"last"}]}}}',
        b'{"output":{"message":{"content":[{"text":"\\ud800","text":"last"}]}}}',
    ]
    for raw in duplicates:
        for framing in ('length', 'chunked', 'eof'): add('decoded-duplicates', raw, framing=framing, split=3)
    invalid = [b'', b' ', b'null null', b'\xef\xbb\xbf{}', b'NaN', b'Infinity', b'01', b'1e9999',
               b'{"output":', b'{"output":{}}x', b'{"x":"\xff"}', b'{"x":"\xed\xa0\x80"}',
               b'{"x":"\\ud800"}', b'{"x":"\\udc00"}', b'{"x":"\\q"}',
               b'{"output":{"message":{"content":[{"text":"ok"}]}},"unknown":1e9999}']
    for raw in invalid:
        for framing in ('length', 'chunked', 'eof'): add('invalid-json', raw, framing=framing, split=1)
    for depth in (0, 1, 124, 125, 126, 127, 128):
        nested = b'[' * depth + b'0' + b']' * depth
        add('unknown-depth', b'{"output":{"message":{"content":[{"text":"ok"}]}},"unknown":' + nested + b'}')
    for number in [b'-0', b'18446744073709551615', b'18446744073709551616', b'-9223372036854775809',
                   b'1.7976931348623157e308', b'1.7976931348623159e308', b'5e-324', b'1e-9999']:
        add('unknown-number', b'{"output":{"message":{"content":[{"text":"ok"}]}},"unknown":' + number + b'}')
    for byte in range(256):
        add('raw-string-byte', b'{"output":{"message":{"content":[{"text":"a' + bytes([byte]) + b'b"}]}}')
    for raw in [response([{'text': 'ok'}]), b'bad', response([])]:
        for framing in ('length', 'chunked', 'eof'):
            for maximum in sorted({1, max(1, len(raw) - 1), len(raw), len(raw) + 1, 256 * MAX}):
                add('response-limit', raw, framing=framing, split=3, max_response=maximum, max_output=1)
    for status in (200, 201, 299, 300, 307, 400, 401, 403, 404, 429, 500, 503, 599):
        for mime in ('application/json', 'application/json; charset=utf-8', 'Application/JSON',
                     ' application/json \t;ignored', 'application/jsonx', 'text/plain', '', None):
            add('headers', response([{'text': 'ok'}]), status=status, content_type=mime)
    for raw in [b'', b'bad', response([{'text': 'ok'}])]:
        for framing, mime, status in itertools.product(('length', 'chunked'), ('application/json', 'wrong'), (200, 403)):
            add('zero-output-first', raw, framing=framing, content_type=mime, status=status, max_output=0)
    for raw in [b'', b'bad', response([{'text': 'ok'}])]:
        add('transport-truncated', raw, framing='truncated', split=1)
        add('declared-length-limit', raw, declared_length=MAX + 1)
        add('declared-length-u64-limit', raw, declared_length=(1 << 64) - 1)
    rng = random.Random(0x434f4e5645525345)
    texts = ['', 'a', 'last', '\x00', 'é', '😀', '\n', ' \'"\\ ']
    for index in range(384):
        parts = []
        for _ in range(rng.randrange(0, 12)):
            shape = rng.randrange(5)
            if shape == 0: parts.append(rng.choice([None, False, 0, [], {}]))
            elif shape == 1: parts.append({'ignored': rng.choice(texts)})
            elif shape == 2: parts.append({'text': rng.choice([None, True, 0, [], {}])})
            else: parts.append({'text': ''.join(rng.choice(texts) for _ in range(rng.randrange(0, 6)))})
        add('generated', response(parts), framing=rng.choice(['length', 'chunked', 'eof']),
            split=rng.choice([0, 1, 7, 31]), max_output=rng.randrange(0, 40))
    prefix = b'{"output":{"message":{"content":[{"text":"ok"}]}},"padding":"'
    for size in (MAX - 1, MAX, MAX + 1):
        raw = prefix + b'x' * (size - len(prefix) - 2) + b'"}'
        for framing in ('length', 'chunked'):
            add('source-boundary', raw, framing=framing, split=65536, max_response=2 * MAX)
    for count in (21836, 21845, 32768):
        raw = b'{"output":{"message":{"content":[{"text":"ok"}]}},"unknown":[' + b','.join([b'0'] * count) + b']}'
        add('forest-profile', raw, framing='chunked', split=16384)
    return rows


def wire(value): return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode()


def input_digest(rows):
    value = hashlib.sha256()
    for label, case_value in rows:
        raw = wire(case_value); value.update(label.encode() + b'\0'); value.update(len(raw).to_bytes(8, 'little')); value.update(raw)
    return value.hexdigest()
