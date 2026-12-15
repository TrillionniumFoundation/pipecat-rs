"""Source-bound Value inputs; the original serde and Context own all expectations."""
from __future__ import annotations
import copy, hashlib, random, struct
from value_forest_fixture import Forest
import context_cases as typed

MAX = 1 << 20

def cases():
    rows = []
    for group, values in typed.groups():
        if group == 'byte-boundaries':
            continue
        rows.extend((group + '/' + label, value) for label, value in values)
    def add(label, value):
        rows.append((label + '/' + str(len(rows)), value))
    shapes = [None, False, True, 0, -1, 1.0, -0.0, '', 'x', [], {}, [None]]
    for value in shapes:
        add('context-shape', value)
        for field in ('messages', 'tools', 'tool_choice'):
            add('context-field-' + field, {field: value})
    for value in [[], [[]], [None], [[], None], [[], None, None],
                  [[], [], 'auto'], [[], None, {'function': 'x'}],
                  [[], None, None, 0]]:
        add('context-sequence', value)
    roles = typed.ROLES + ['unknown', '', 'Assistant', None, 0, 3, 3.0, [], {}]
    roles += [{name: value} for name in typed.ROLES for value in (None, [], {}, '', 0)]
    roles += [{'assistant': None, 'user': None}, {'unknown': None}]
    for role in roles:
        add('role', {'messages': [{'role': role}]})
        add('role-sequence', {'messages': [[role]]})
    base = dict(role='assistant', content='hello', tool_calls=[], tool_call_id=None, name=None)
    for field in base:
        for value in shapes:
            item = dict(base); item[field] = value
            add('message-field-' + field, {'messages': [item]})
        item = dict(base); del item[field]
        add('message-missing-' + field, {'messages': [item]})
    values = ['assistant', 'hello', [], None, None]
    for length in range(8):
        add('message-sequence-length', {'messages': [(values + [None, None])[:length]]})
    for position in range(5):
        for value in shapes:
            item = list(values); item[position] = value
            add('message-sequence-field', {'messages': [item]})
    for value in shapes:
        add('call-shape', {'messages': [dict(role='assistant', tool_calls=[value])]})
        add('definition-shape', {'tools': [value]})
    for call in [dict(id='i', name='n', arguments={}), ['i', 'n', {}]]:
        for position, field in enumerate(('id', 'name', 'arguments')):
            for value in shapes + [2**64-1, -(2**63), {'z': [1.0, -0.0, 1, None]}]:
                item = copy.deepcopy(call)
                item[position if isinstance(item, list) else field] = value
                add('call-field-' + field, {'messages': [dict(role='assistant', tool_calls=[item])]})
        for length in range(5):
            add('call-sequence-length', {'messages': [dict(role='assistant', tool_calls=[['i', 'n', {}, 0][:length]])]})
    for definition in [dict(name='n', description='d', parameters={}), ['n', 'd', {}]]:
        for position, field in enumerate(('name', 'description', 'parameters')):
            for value in shapes:
                item = copy.deepcopy(definition)
                item[position if isinstance(item, list) else field] = value
                add('definition-field-' + field, {'tools': [item]})
        for length in range(5):
            add('definition-sequence-length', {'tools': [['n', 'd', {}, 0][:length]]})
    choices = ['auto', 'none', 'required', 'function', 'unknown', '', 0, 1, None, [], {}]
    choices += [{kind: value} for kind in ('auto', 'none', 'required', 'function', 'unknown')
                for value in shapes]
    choices += [{'auto': None, 'none': None}, ['function', 'name']]
    for choice in choices:
        add('choice', dict(tool_choice=choice))
    for part in typed.variants():
        kind = part['type']
        for field in part:
            for value in shapes:
                item = dict(part); item[field] = value
                add('part-' + kind + '-' + field, {'messages': [dict(role='assistant', content=[item])]})
            item = dict(part); del item[field]
            add('part-missing-' + kind + '-' + field, {'messages': [dict(role='assistant', content=[item])]})
        add('part-extra-' + kind, {'messages': [dict(role='assistant', content=[dict(part, extra={'x': [0, True]})])]})
        fields = [value for key, value in part.items() if key != 'type']
        for item in [[], [kind], [kind] + fields, [kind, {k: v for k, v in part.items() if k != 'type'}],
                     [kind] + fields + [None], [typed.variants().index(part)] + fields]:
            add('part-sequence-' + kind, {'messages': [dict(role='assistant', content=[item])]})
    for value in shapes + [[0, 255, 128], [256], [-1], [0.0], [1.0], [-0.0], ['1'], [True]]:
        add('redacted-byte-schema', {'messages': [dict(role='assistant', content=[dict(type='bedrock_redacted', data=value)])]})
    for value in shapes:
        add('untagged-content', {'messages': [dict(role='assistant', content=value)]})
    for depth in (0, 1, 127, 128, 129, 256):
        arguments = {'x': typed.deep(depth)}
        add('deep-argument', {'messages': [typed.message(content=[typed.metadata()], calls=[typed.call(arguments=arguments)])]})
    huge = 'x' * (MAX - 512)
    for kind in ('bedrock_reasoning', 'gemini_text', 'thinking'):
        part = dict(type=kind, text=huge, signature=None)
        if kind == 'gemini_text':
            part.update(thought=False, incomplete=False)
        for count in (1, 8, 9):
            add('history-' + kind, {'messages': [dict(role='assistant', content=[part] * count)]})
    rng = random.Random(0x43545856414c5545)
    for index in range(256):
        item = {'messages': [dict(role=rng.choice(typed.ROLES), content=rng.choice(['', None, []]))]}
        item[rng.choice(('messages', 'tools', 'tool_choice', 'unknown'))] = copy.deepcopy(rng.choice(shapes))
        add('seeded-schema-' + str(index), item)
    return rows

def wire(value):
    forest = Forest(); root = forest.add(value); nodes, strings = forest.wire()
    if len(nodes) > MAX or len(strings) > MAX:
        raise ValueError('corpus input exceeds borrowed Value profile')
    return nodes, strings, root

def input_digest(rows):
    digest = hashlib.sha256()
    for label, value in rows:
        nodes, strings, root = wire(value)
        for data in (label.encode(), nodes, strings, struct.pack('<I', root)):
            digest.update(struct.pack('<Q', len(data))); digest.update(data)
    return digest.hexdigest()
