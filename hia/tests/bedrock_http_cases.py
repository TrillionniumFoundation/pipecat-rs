"""Raw HTTP/1 stimuli; all outcomes come from the unchanged complete client."""
from __future__ import annotations
import base64, hashlib, itertools, json, random

MAX = 1 << 20
BODY = b'{"output":{"message":{"content":[{"text":"ok"}]}}}'

def case(raw, *, split=0, max_response=MAX, max_output=MAX):
    return dict(wire=base64.b64encode(raw).decode(), split=split, eof=True,
                max_response=max_response, max_output=max_output)

def payload(value): return base64.b64decode(value['wire'], validate=True)

def message(body=BODY, *, status=b'HTTP/1.1 200 OK', headers=None, ending=b'\r\n'):
    if headers is None:
        headers = [b'Content-Type: application/json', b'Content-Length: ' + str(len(body)).encode()]
    return status + ending + b''.join(row + ending for row in headers) + ending + body

def chunked(body=BODY, *, chunk_size=7, extension=b'', trailers=b'', ending=b'\r\n'):
    result = bytearray()
    for start in range(0, len(body), chunk_size):
        part = body[start:start + chunk_size]
        result.extend(format(len(part), 'x').encode() + extension + ending + part + ending)
    result.extend(b'0' + extension + ending + trailers + ending)
    return bytes(result)

def cases():
    rows = []
    def add(label, raw, **kw): rows.append((label + '/' + str(len(rows)), case(raw, **kw)))
    mime = b'Content-Type: application/json'
    length = b'Content-Length: ' + str(len(BODY)).encode()
    te = b'Transfer-Encoding: chunked'
    for version, ending, split in itertools.product((b'HTTP/1.0', b'HTTP/1.1'), (b'\r\n', b'\n'), (0, 1, 3, 17)):
        add('basic-length', message(status=version + b' 200 OK', ending=ending), split=split)
        add('basic-eof', message(status=version + b' 200 OK', headers=[mime], ending=ending), split=split)
        add('basic-chunked', message(chunked(), status=version + b' 200 OK', headers=[mime, te], ending=ending), split=split)
    for code in (b'000', b'099', b'100', b'101', b'102', b'103', b'199', b'200', b'201', b'204', b'205', b'206',
                 b'299', b'300', b'301', b'302', b'307', b'308', b'400', b'403', b'429', b'500', b'599', b'600', b'999'):
        for body in (b'', BODY): add('status', message(body, status=b'HTTP/1.1 ' + code + b' Test'))
    for status in (b'', b'HTTP/0.9 200 OK', b'HTTP/1.2 200 OK', b'HTTP/2.0 200 OK', b'http/1.1 200 OK',
                   b'HTTP/1.1 20 OK', b'HTTP/1.1 2000 OK', b'HTTP/1.1 200', b'HTTP/1.1 200 ',
                   b'HTTP/1.1  200 OK', b'HTTP/1.1\t200 OK', b'HTTP/1.1 200\tOK', b'HTTP/1.1 200\x00OK',
                   b'HTTP/1.1 200 \xff', b'HTTP/1.1 200 \xc3\xa9'):
        add('status-grammar', message(status=status), split=1)
    for prefix in (b'\r\n', b'\n', b'\r\n\r\n', b'\n\n', b' ', b'\t', b'\x00', b'garbage\r\n'):
        add('leading', prefix + message(), split=1)
    for informational in (b'100 Continue', b'102 Processing', b'103 Early Hints', b'199 Other'):
        for count in (1, 2, 10):
            add('informational', (b'HTTP/1.1 ' + informational + b'\r\nX-I: yes\r\n\r\n') * count + message(), split=3)
        add('informational-eof', b'HTTP/1.1 ' + informational + b'\r\n\r\n')
        add('informational-invalid-cl', b'HTTP/1.1 ' + informational + b'\r\nContent-Length: bad\r\n\r\n' + message())
    for byte in range(256):
        token = bytes([byte])
        add('reason-byte', message(status=b'HTTP/1.1 200 a' + token + b'b'))
        add('header-name-byte', message(headers=[mime, length, b'X-A' + token + b'B: v']))
        add('header-value-byte', message(headers=[mime, length, b'X-Test: a' + token + b'b']))
    for row in (b': value', b'X', b'X:', b'X : v', b'X\t: v', b' X: v', b'\tX: v', b'X: a\r\n b',
                b'X: a\r\n\tb', b'X: a\n b', b'X: a\r b', b'X: a\x00b', b'X: a\x7fb'):
        add('header-grammar', message(headers=[mime, length, row]), split=1)
    for count in (0, 1, 97, 98, 99, 100, 101, 102, 255):
        add('header-count', message(headers=[mime, length] + [b'X: y'] * count))
    for count in (8190, 8191, 8192, 16384, 65535, 65536, 327680, 417792, 417793, MAX - 128):
        add('header-bytes', message(headers=[mime, length, b'X: ' + b'a' * count]), split=65536)
    mime_values = [b'application/json', b'Application/JSON', b'application/json; charset=utf-8', b'', b' ',
                   b'\tapplication/json\t', b'application/json ', b'application/json\x0b', b'application/json\x7f',
                   b'application/json;\xff', b'text/plain', b'application/json, application/json']
    for value in mime_values:
        for name in (b'Content-Type', b'content-type', b'CoNtEnT-TyPe'):
            add('mime', message(headers=[name + b': ' + value, length]))
    for first, second in itertools.product((b'application/json', b'wrong'), repeat=2):
        add('mime-duplicates', message(headers=[b'Content-Type: ' + first, b'content-type: ' + second, length]))
    numbers = [b'', b'0', b'00', b'000' + str(len(BODY)).encode(), str(len(BODY)).encode(),
               str(len(BODY) - 1).encode(), str(len(BODY) + 1).encode(), b'+1', b'-1', b'1.0', b'0x10', b'1e2',
               b' 48 ', b'\t48\t', b'48,48', b'48, 48', b'48,49', b'48,,48', b',48', b'48,',
               b'9223372036854775807', b'9223372036854775808', b'18446744073709551613',
               b'18446744073709551614', b'18446744073709551615', b'18446744073709551616', b'9' * 64]
    for value in numbers:
        for status, content_type in ((b'200', mime), (b'403', mime), (b'200', b'Content-Type: wrong')):
            add('content-length', message(status=b'HTTP/1.1 ' + status + b' Test', headers=[content_type, b'Content-Length: ' + value]), split=3)
    for first, second in itertools.product((b'0', str(len(BODY)).encode(), b'bad', b'18446744073709551615'), repeat=2):
        add('content-length-duplicates', message(headers=[mime, b'Content-Length: ' + first, b'content-length: ' + second]))
    for raw in (b'', b'bad', BODY):
        add('previous-u64-sentinel', message(raw, headers=[mime, b'Content-Length: 18446744073709551615']))
    return finish_cases(rows, add, mime, length, te)

def finish_cases(rows, add, mime, length, te):
    transfers = [b'', b'chunked', b'Chunked', b'CHUNKED', b'identity', b'gzip', b'compress', b'chunked, gzip',
                 b'gzip, chunked', b'chunked, chunked', b' chunked ', b'\tchunked\t', b'chunked;', b'chunked;ext=1',
                 b',chunked', b'chunked,', b'chunked,,chunked', b'notchunked', b'chunked\x7f']
    for value in transfers:
        for content_length in (None, length, b'Content-Length: bad', b'Content-Length: 18446744073709551615'):
            headers = [mime, b'Transfer-Encoding: ' + value]
            if content_length is not None: headers.append(content_length)
            add('transfer-encoding', message(chunked(), headers=headers), split=3)
    for first, second in itertools.product((b'chunked', b'gzip', b'identity'), repeat=2):
        add('transfer-duplicates', message(chunked(), headers=[mime, b'Transfer-Encoding: ' + first, b'transfer-encoding: ' + second]))
    for size in (1, 2, 7, len(BODY)):
        for extension in (b'', b';x', b';x=1', b';x="a;b"', b';', b' ;x', b'\t;x', b' ', b'\t', b';\xff', b';\x00'):
            add('chunk-extension', message(chunked(chunk_size=size, extension=extension), headers=[mime, te]), split=1)
    for token in (b'', b'0', b'00', b'00000000000000000', b'+1', b'-1', b'0x1', b'G', b'ffffffffffffffff',
                  b'10000000000000000', b'7fffffffffffffff', b'8000000000000000', b'1 '):
        add('chunk-size', message(token + b'\r\n' + BODY + b'\r\n0\r\n\r\n', headers=[mime, te]), split=1)
    for byte in range(256):
        add('chunk-size-byte', message(bytes([byte]) + b'\r\nx\r\n0\r\n\r\n', headers=[mime, te]))
        add('chunk-extension-byte', message(chunked(extension=b';a' + bytes([byte]) + b'b'), headers=[mime, te]))
    for ending in (b'\n', b'\r', b'\r\n', b'\n\r', b'\r\r\n'):
        add('chunk-ending', message(chunked(ending=ending), headers=[mime, te]), split=1)
    for trailer in (b'', b'X: y\r\n', b'Content-Length: 999\r\n', b'Transfer-Encoding: gzip\r\n',
                    b'Content-Type: wrong\r\n', b'X: y\n', b'X : y\r\n', b'bad\r\n', b': bad\r\n',
                    b'X: a\x00b\r\n', b'X: \xff\r\n', b'X: a\r\n b\r\n'):
        add('trailers', message(chunked(trailers=trailer), headers=[mime, te]), split=1)
    for count in (99, 100, 101, 102):
        add('trailer-count', message(chunked(trailers=b'X: y\r\n' * count), headers=[mime, te]))
    for kind, raw in [('length', message()), ('chunked', message(chunked(), headers=[mime, te])), ('eof', message(headers=[mime]))]:
        for stop in range(len(raw) + 1): add('every-prefix-' + kind, raw[:stop], split=7)
        for suffix in (b'x', b'\r\n', message(), b'\x00\xff'):
            add('after-complete-' + kind, raw + suffix, split=1)
    for content in (b'', b'bad', BODY, b'{"output":{"message":{"content":[]}}}',
                    b'{"output":{"message":{"content":[{"text":"first","text":"last"}]}}}',
                    b'{"output":{"message":{"content":[{"text":"ok"}]}},"unknown":1e9999}'):
        for mode in ('length', 'chunked', 'eof'):
            raw = message(content) if mode == 'length' else message(chunked(content), headers=[mime, te]) if mode == 'chunked' else message(content, headers=[mime])
            for maximum in sorted({1, max(1, len(content) - 1), max(1, len(content)), len(content) + 1, 256 * MAX}):
                add('limits-' + mode, raw, max_response=maximum, max_output=1, split=3)
            add('zero-first-' + mode, raw, max_output=0)
    for bad in (b'', b'bad', message(status=b'HTTP/1.1 403 Bad'), message(headers=[mime, b'Content-Length: bad']),
                message(chunked(extension=b';\x00'), headers=[mime, te])):
        add('zero-before-wire', bad, max_output=0, split=1)
    rng = random.Random(0x4854545057495245)
    bases = [message(), message(chunked(), headers=[mime, te]), message(headers=[mime])]
    for _ in range(512):
        raw = bytearray(rng.choice(bases))
        for _ in range(rng.randrange(1, 4)):
            action = rng.randrange(3); at = rng.randrange(len(raw) + 1)
            if action == 0 and at < len(raw): raw[at] = rng.randrange(256)
            elif action == 1: raw[at:at] = bytes([rng.randrange(256)])
            elif at < len(raw): del raw[at]
        add('seeded-wire-mutation', bytes(raw), split=rng.choice((0, 1, 7, 31)))
    prefix = b'{"output":{"message":{"content":[{"text":"ok"}]}},"padding":"'
    for size in (MAX - 1, MAX, MAX + 1):
        body = prefix + b'x' * (size - len(prefix) - 2) + b'"}'
        add('body-boundary-length', message(body), max_response=2 * MAX, split=65536)
        add('body-boundary-chunked', message(chunked(body, chunk_size=65536), headers=[mime, te]), max_response=2 * MAX, split=65536)
    assert len({label for label, _ in rows}) == len(rows)
    assert all(len(payload(value)) <= 2 * MAX for _, value in rows)
    return rows

def wire(value): return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode()

def input_digest(rows):
    result = hashlib.sha256()
    for label, value in rows:
        raw = wire(value); result.update(label.encode() + b'\0'); result.update(len(raw).to_bytes(8, 'little')); result.update(raw)
    return result.hexdigest()
