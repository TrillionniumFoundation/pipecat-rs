"""Raw request bytes only; expectations belong to the unchanged Rust oracle."""
from __future__ import annotations
import copy, hashlib, json, math, random, struct
from bedrock_body_cases import cases as typed_cases, base, wire
from completion_request_value_cases import defaults


def exclusion(case):
    for key in ('request_temperature_bits', 'settings_temperature_bits', 'settings_top_p_bits'):
        if key in case and not math.isfinite(struct.unpack('<d', struct.pack('<Q', case[key]))[0]):
            return 'post-serde-nonfinite-bits'
    context = case['request']['context']
    if isinstance(context, dict):
        for message in context.get('messages', []):
            if isinstance(message, dict) and isinstance(message.get('content'), list):
                for part in message['content']:
                    if isinstance(part, dict) and part.get('type') == 'bedrock_redacted' and len(part['data']) >= 65535:
                        return 'opaque-byte-array-profile'
    return None


def request(case):
    """Encode explicit defaults and finite sampling values into real JSON."""
    value = copy.deepcopy(case['request'])
    if 'settings' in value:
        complete = defaults()
        for key, item in value['settings'].items():
            if key == 'base': complete['base'].update(item)
            else: complete[key] = item
        value['settings'] = complete
    for key, target in [('request_temperature_bits', None),
                        ('settings_temperature_bits', 'temperature'), ('settings_top_p_bits', 'top_p')]:
        if key not in case: continue
        number = struct.unpack('<d', struct.pack('<Q', case[key]))[0]
        if not math.isfinite(number): raise ValueError('post-serde nonfinite values have no JSON spelling')
        if target is None: value['temperature'] = number
        else:
            value.setdefault('settings', defaults())
            value['settings'][target] = dict(state='value', value=number)
    return wire(value)


def oracle_input(raw, streaming):
    # Preserve source ordering, escape spellings and duplicates inside request.
    return b'{"request":' + raw + b',"streaming":' + (b'true' if streaming else b'false') + b'}'


def cases():
    rows = [('original/' + label, request(case), int(case['streaming']))
            for label, case in typed_cases() if exclusion(case) is None]
    assert len(rows) == 2742
    directed = [
        b'{"model":"..","model":"m","context":{"messages":[{"role":"user","content":"last"}]}}',
        b'{"model":"..","mod\\u0065l":"m","context":{"messages":[{"role":"user","content":"escaped"}]}}',
        b'{"model":"m","context":null,"context":{"messages":[{"role":"user","content":"retained"}]}}',
        b'{"model":"m","context":{"messages":null,"messages":[{"role":"wrong","role":"user","content":"retained"}]}}',
        b'{"model":"m","context":{"messages":[{"role":"user","content":"a","content":"b"}]},"temperature":2,"temperature":0.5}',
        b'{"model":"m","context":{"messages":[{"role":"user","content":"a"}]},"max_tokens":0,"max_tokens":1}',
        b'{"model":"m","context":{"messages":[{"role":"assistant","content":null,"tool_calls":[{"id":"i","name":"f","arguments":{"x":0,"\\u0078":1}}]}]},"extra":{"additional_model_fields":{"a":0,"a":{"z":1}}}}',
        b'{"model":"m","context":{"messages":[{"role":"user","content":"\\ud83d\\ude00\\u0000"}]},"unknown":{"a":[1,2],"a":null}}',
        b'{"model":"m","context":{"messages":[{"role":"user","content":"x"}]},"temperature":-0}',
        b'{"model":"m","context":{"messages":[{"role":"user","content":"x"}]},"temperature":1e0}',
    ]
    for index, raw in enumerate(directed):
        for streaming in (0, 1): rows.append(('directed/' + str(index) + '/' + str(streaming), raw, streaming))
    rng = random.Random(0x42504a534f4e)
    for index in range(256):
        value = copy.deepcopy(base()['request'])
        text = ''.join(rng.choice(['a', 'é', '😀', '\x00', '\n', '\\', '"']) for _ in range(rng.randrange(1, 32)))
        value['context']['messages'][0]['content'] = text
        fields = list(value.items()); rng.shuffle(fields)
        raw = json.dumps(dict(fields), ensure_ascii=bool(index % 2),
                         indent=2 if index % 3 == 0 else None,
                         separators=None if index % 3 == 0 else (',', ':')).encode()
        if index % 4 == 0:
            raw = b'{"model":"..",' + raw[1:]
        rows.append(('spellings/' + str(index), b' \r\n\t' + raw + b' \t\n', index % 2))
    return rows


def input_digest(rows):
    value = hashlib.sha256()
    for label, raw, streaming in rows:
        value.update(label.encode() + b'\0' + bytes([streaming]))
        value.update(len(raw).to_bytes(8, 'little')); value.update(raw)
    return value.hexdigest()
