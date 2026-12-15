"""Source-bound CompletionRequest values; original serde owns all outcomes."""
from __future__ import annotations
import copy, hashlib, random, struct
from context_value_cases import wire

FIELDS = ['base', 'system_instruction', 'temperature', 'max_tokens', 'top_p',
          'top_k', 'frequency_penalty', 'presence_penalty', 'seed',
          'filter_incomplete_user_turns', 'user_turn_completion_config']
CONFIG = dict(instructions=None, complete_marker='●', incomplete_short_marker='◐',
              incomplete_long_marker='○', incomplete_short_timeout=5.0,
              incomplete_long_timeout=10.0, incomplete_short_prompt=None,
              incomplete_long_prompt=None)

def defaults():
    value = {name: {'state': 'not_given'} for name in FIELDS[1:]}
    return dict(base=dict(model={'state': 'not_given'}, extra={}), **value)

def request():
    return dict(model='us.amazon.nova-lite-v1:0', context={})

def cases():
    rows = []
    def add(label, value): rows.append((label + '/' + str(len(rows)), value))
    shapes = [None, False, True, 0, -1, 1.0, -0.0, '', 'x', [], {}, [None]]
    numbers = [0, 1, (1 << 32)-1, 1 << 32, (1 << 53)-1, (1 << 53)+1,
               (1 << 63)-1, 1 << 63, (1 << 64)-1, -(1 << 63), -1,
               0.0, -0.0, 0.5, 1.0, -1.0, 1e-300, 1e300]
    for value in shapes: add('request-shape', value)
    add('minimum', request())
    full = dict(settings=defaults(), **request(), system_instruction=None,
                temperature=None, max_tokens=None, extra={})
    add('full', full)
    order = ['settings', 'model', 'context', 'system_instruction', 'temperature', 'max_tokens', 'extra']
    sequence = [full[name] for name in order]
    for length in range(10): add('request-sequence-length', (sequence + [None]*3)[:length])
    for field in order:
        missing = copy.deepcopy(full); del missing[field]; add('request-missing-' + field, missing)
        for value in shapes + numbers:
            item = copy.deepcopy(full); item[field] = value; add('request-field-' + field, item)
    for value in [None, {}, [], defaults(), [defaults()[name] for name in FIELDS]]:
        add('settings-shape', dict(request(), settings=value))
    for name in FIELDS:
        item = defaults(); del item[name]; add('settings-missing-' + name, dict(request(), settings=item))
    base_values = [None, {}, [], {'model': {'state': 'not_given'}}, {'extra': {}},
                   [{'state': 'not_given'}, {}], [{'state': 'not_given'}],
                   [{'state': 'not_given'}, {}, None]]
    for value in base_values:
        item = defaults(); item['base'] = value; add('base-shape', dict(request(), settings=item))
    valid_payload = dict(model='alternate', system_instruction='system', temperature=0.7,
                         max_tokens=200, top_p=0.9, top_k=17, frequency_penalty=-1.0,
                         presence_penalty=2.0, seed=-9, filter_incomplete_user_turns=True,
                         user_turn_completion_config=CONFIG)
    for name, payload in valid_payload.items():
        variants = list(shapes)
        variants += [{'state': state} for state in ['not_given','null','value','unknown','',0,1,2,3,None]]
        variants += [{'state': state, 'value': value}
                     for state in ['not_given','null','value',0,1,2]
                     for value in shapes + [payload]]
        variants += [[state] for state in ['not_given','null','value',0,1,2]]
        variants += [[state, value] for state in ['not_given','null','value',0,1,2]
                     for value in shapes + [payload]]
        variants += [{'state':'value','value':value} for value in numbers]
        variants += [{'state':'value','value':payload,'ignored':{'x':[1,-0.0]}},
                     ['value',payload,None], {'value':payload}]
        for value in variants:
            item = defaults()
            if name == 'model': item['base']['model'] = value
            else: item[name] = value
            add('setting-' + name, dict(request(), settings=item))
    for value in shapes + [dict(z=[0,-0.0,1.0,1,None], a={'nested':'é'})]:
        item = defaults(); item['base']['extra'] = value
        add('base-extra', dict(request(), settings=item))
        add('request-extra', dict(request(), extra=value))
    config_order = list(CONFIG)
    config_sequence = [CONFIG[name] for name in config_order]
    configs = shapes + [CONFIG] + [(config_sequence+[None]*2)[:n] for n in range(11)]
    for name in CONFIG:
        item = copy.deepcopy(CONFIG); del item[name]; configs.append(item)
        for value in shapes + numbers:
            item = copy.deepcopy(CONFIG); item[name] = value; configs.append(item)
    for config in configs:
        item = defaults(); item['user_turn_completion_config'] = dict(state='value', value=config)
        add('turn-config', dict(request(), settings=item))
    for context in [{}, [], {'messages':[{'role':'user','content':'hello'}]},
                    {'messages':[{'role':'tool'}]}, {'messages':None},
                    {'messages':[['assistant', [['bedrock_redacted',[0,255]]]]]},
                    {'tools':[{'name':'n','description':'d','parameters':{'x':[-0.0,1.0,1]}}]},
                    {'messages':[{'role':'assistant','tool_calls':[{'id':'i','name':'n','arguments':[]}]}]}]:
        add('context-schema', dict(request(), context=context))
    rng = random.Random(0x52455155455354)
    for index in range(256):
        item = copy.deepcopy(full)
        for _ in range(rng.randrange(1,4)):
            item[rng.choice(order)] = copy.deepcopy(rng.choice(shapes + numbers))
        add('seeded-schema', item)
    return rows

def input_digest(rows):
    digest = hashlib.sha256()
    for label, value in rows:
        nodes, strings, root = wire(value)
        for data in (label.encode(), nodes, strings, struct.pack('<I',root)):
            digest.update(struct.pack('<Q',len(data))); digest.update(data)
    return digest.hexdigest()
