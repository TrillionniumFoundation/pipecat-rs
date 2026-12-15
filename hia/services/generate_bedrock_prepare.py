#!/usr/bin/env python3
"""Author the isolated Bedrock prepare transaction and checked Core recipe.

Existing qualified source files are read-only inputs. The two name recognizers
are new implementations inside this composition and are explicitly replaced,
never described as unchanged imported function bytes.
"""
from pathlib import Path
import argparse
import hashlib
import json
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / 'protocol'))
from generate_bedrock_admission import F
from generate_json_normalize import allocate, borrow, cleanup, end_loans
from generate_completion_request_json import split_functions, strict_object, NAME
from generate_context_value import NAMES as CONTEXT_NAMES, IDS as CONTEXT_IDS
from generate_completion_request_value import NAMES as REQUEST_NAMES, IDS as REQUEST_IDS
from bedrock_prepare_constants import rewrite as rewrite_constants

MAX = 1 << 20
BAD, SMALL, ALLOC, LIMIT, INTERNAL = range(0x80001401, 0x80001406)
NONE = (1 << 64) - 1
EXPORTS = ['pc_bedrock_prepare_size', 'pc_bedrock_prepare_write']
REPLACEMENTS = ['_cval_name', '_rq_name']
UNITS = ['services/bedrock_admission', 'services/bedrock_body', 'protocol/value_json']
HEADER = 'hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_prepare\n'
PROFILE = 'bedrock_prepare_v1'
HELPERS = ['services/generate_bedrock_prepare.py', 'services/bedrock_prepare_constants.py',
           'services/generate_bedrock_admission.py', 'services/generate_completion_request_json.py',
           'services/generate_context_value.py', 'services/generate_completion_request_value.py',
           'protocol/generate_json_normalize.py', 'protocol/generate_json_number_format.py']


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def names_source():
    parts = [HEADER]
    for symbol, names, identifiers in [('_cval_name', CONTEXT_NAMES, CONTEXT_IDS),
                                       ('_rq_name', REQUEST_NAMES, REQUEST_IDS)]:
        if (names != sorted(set(names)) or any(not name or not name.isascii() for name in names)
                or identifiers != {name: index for index, name in enumerate(names)}):
            raise ValueError('source classifier names/ordinals changed: ' + symbol)
        f = F(symbol, ['readbuf', 'u64', 'u64'])
        f.j('name0', *f.p)
        for index, name in enumerate(names):
            p, at, size = f.block('name' + str(index), ['readbuf', 'u64', 'u64'])
            following = 'name' + str(index + 1)
            f.br(f.cmp('eq', size, f.c(len(name))), 'bytes' + str(index),
                 [p, at, size], following, [p, at, size])
            p, at, size = f.block('bytes' + str(index), ['readbuf', 'u64', 'u64'])
            matches = f.c(True, 'bool')
            raw = name.encode('ascii')
            # Every chunk is read, in increasing byte order, even after a
            # mismatch. _vf_load reads each byte in increasing order as well.
            # The original callers already validate this entire selected span.
            for offset in range(0, len(raw), 8):
                chunk = raw[offset:offset + 8]
                value = f.call('_vf_load', [p, f.cast(f.add(at, f.c(offset)), 'usize'),
                                            f.c(len(chunk), 'usize')])
                matches = f.both(matches, f.cmp('eq', value, f.c(int.from_bytes(chunk, 'little'))))
            f.br(matches, 'found' + str(index), [], following, [p, at, size])
            f.block('found' + str(index)); f.ret(f.c(index))
        f.block('name' + str(len(names)), ['readbuf', 'u64', 'u64'])
        f.ret(f.c(NONE)); parts.append(f.end())
    return '\n'.join(parts)


def eq(f, a, b):
    return f.cmp('eq', a, b)


def length(f, value):
    return f.op('buffer.len', [value], 'usize')


def read32(f, value, offset):
    return f.call('_vf_load', [value, f.c(offset, 'usize'), f.c(4, 'usize')])


def mapped(f, status, stage):
    if stage == 'admission':
        allocation, profile = 0x80001205, 0x80001206
        result = status
    elif stage == 'body':
        allocation, profile = 0x80001003, 0x80001004
        original = f.both(f.cmp('ge', status, f.c(0x80001010, 'u32')),
                          f.cmp('le', status, f.c(0x8000101c, 'u32')))
        result = f.sel(original, status, f.c(INTERNAL, 'u32'), 'u32')
    else:
        allocation, profile = 0x80000a04, 0x80000a05
        result = f.c(INTERNAL, 'u32')
    result = f.sel(eq(f, status, f.c(allocation, 'u32')), f.c(ALLOC, 'u32'), result, 'u32')
    return f.sel(eq(f, status, f.c(profile, 'u32')), f.c(LIMIT, 'u32'), result, 'u32')


def driver_source():
    parts = [HEADER]
    # Two inputs, root/stream, three caller outputs, internal writing mode.
    types = ['readbuf', 'readbuf', 'u32', 'u32', 'mutbuf', 'mutbuf', 'mutbuf', 'u32']
    f = F('_bp_run', types, 'u32', alloc=True)
    f.br(f.cmp('le', f.p[3], f.c(1, 'u32')), 'initial', f.p,
         'return', [f.c(BAD, 'u32')])
    a = f.block('initial', types)
    meta, ok = allocate(f, f.c(32, 'usize'))
    f.br(ok, 'admit_size', a + [meta], 'cleanup1', [meta, f.c(ALLOC, 'u32')])

    a = f.block('admit_size', types + ['buffer'])
    n, p, root, streaming, out, model, public_meta, writing, meta = a
    m = borrow(f, meta, True)
    status = f.call('pc_bedrock_admission_size', [n, p, root, m], 'u32'); end_loans(f, m)
    f.br(eq(f, status, f.c(0, 'u32')), 'allocate_context', a,
         'cleanup1', [meta, mapped(f, status, 'admission')])

    a = f.block('allocate_context', types + ['buffer']); meta = a[-1]
    m = borrow(f, meta)
    nb, pb = read32(f, m, 8), read32(f, m, 12); end_loans(f, m)
    desc, dok = allocate(f, f.cast(nb, 'usize'))
    pool, pok = allocate(f, f.cast(pb, 'usize'))
    resolved, rok = allocate(f, f.c(64, 'usize'))
    owners = [meta, desc, pool, resolved]
    f.br(f.both(f.both(dok, pok), rok), 'admit_extract', a + owners[1:],
         'cleanup4', owners + [f.c(ALLOC, 'u32')])
    owned4 = types + ['buffer'] * 4

    a = f.block('admit_extract', owned4)
    n, p, root, streaming, out, model, public_meta, writing, meta, desc, pool, resolved = a
    d, q, r, m = [borrow(f, owner, True) for owner in (desc, pool, resolved, meta)]
    status = f.call('pc_bedrock_admission_extract', [n, p, root, d, q, r, m], 'u32')
    end_loans(f, d, q, r, m)
    f.br(eq(f, status, f.c(0, 'u32')), 'body_size', a,
         'cleanup4', a[-4:] + [mapped(f, status, 'admission')])

    a = f.block('body_size', owned4)
    n, p, root, streaming, out, model, public_meta, writing, meta, desc, pool, resolved = a
    d, q, r = [borrow(f, owner) for owner in (desc, pool, resolved)]; m = borrow(f, meta, True)
    status = f.call('pc_bedrock_body_size', [d, q, n, p, r, streaming, m], 'u32')
    end_loans(f, d, q, r, m)
    f.br(eq(f, status, f.c(0, 'u32')), 'allocate_body', a,
         'cleanup4', a[-4:] + [mapped(f, status, 'body')])

    a = f.block('allocate_body', owned4); meta = a[-4]
    m = borrow(f, meta); nb, pb = read32(f, m, 4), read32(f, m, 8); end_loans(f, m)
    nodes, nok = allocate(f, f.cast(nb, 'usize')); strings, pok = allocate(f, f.cast(pb, 'usize'))
    f.br(f.both(nok, pok), 'body_write', a + [nodes, strings],
         'cleanup6', a[-4:] + [nodes, strings, f.c(ALLOC, 'u32')])
    owned6 = types + ['buffer'] * 6

    a = f.block('body_write', owned6)
    n, p, root, streaming, out, model, public_meta, writing, meta, desc, pool, resolved, nodes, strings = a
    d, q, r = [borrow(f, owner) for owner in (desc, pool, resolved)]
    v, s, m = [borrow(f, owner, True) for owner in (nodes, strings, meta)]
    status = f.call('pc_bedrock_body_write', [d, q, n, p, r, streaming, v, s, m], 'u32')
    end_loans(f, d, q, r, v, s, m)
    f.br(eq(f, status, f.c(0, 'u32')), 'json_size', a,
         'cleanup6', a[-6:] + [mapped(f, status, 'body')])

    a = f.block('json_size', owned6); nodes, strings = a[-2:]
    v, s = borrow(f, nodes), borrow(f, strings)
    status = f.call('pc_value_json_size', [v, s, f.c(0, 'u32')], 'u32'); end_loans(f, v, s)
    f.br(f.cmp('lt', status, f.c(0x80000000, 'u32')), 'allocate_json', a + [status],
         'cleanup6', a[-6:] + [mapped(f, status, 'json')])

    a = f.block('allocate_json', owned6 + ['u32'])
    serialized, ok = allocate(f, f.cast(a[-1], 'usize'))
    f.br(ok, 'json_write', a[:-1] + [serialized, a[-1]],
         'cleanup7', a[-7:-1] + [serialized, f.c(ALLOC, 'u32')])
    owned7 = types + ['buffer'] * 7 + ['u32']

    a = f.block('json_write', owned7)
    nodes, strings, serialized, json_bytes = a[-4:]
    v, s, j = borrow(f, nodes), borrow(f, strings), borrow(f, serialized, True)
    status = f.call('pc_value_json_write', [v, s, f.c(0, 'u32'), j], 'u32'); end_loans(f, v, s, j)
    f.br(eq(f, status, json_bytes), 'capacity', a,
         'cleanup7', a[-8:-1] + [mapped(f, status, 'json')])

    a = f.block('capacity', owned7)
    n, p, root, streaming, out, model, public_meta, writing, meta, desc, pool, resolved, nodes, strings, serialized, json_bytes = a
    m = borrow(f, meta); model_bytes = f.cast(read32(f, m, 20), 'usize'); end_loans(f, m)
    fit = f.both(f.cmp('ge', length(f, out), f.cast(json_bytes, 'usize')),
                 f.cmp('ge', length(f, model), model_bytes))
    fit = f.both(f.cmp('ge', length(f, public_meta), f.c(32, 'usize')),
                 f.either(eq(f, writing, f.c(0, 'u32')), fit))
    f.br(fit, 'mode', a, 'cleanup7', a[-8:-1] + [f.c(SMALL, 'u32')])

    a = f.block('mode', owned7)
    f.br(eq(f, a[7], f.c(0, 'u32')), 'metadata', a, 'copy', a)
    a = f.block('copy', owned7)
    out, model, meta, strings, serialized = a[4], a[5], a[8], a[13], a[14]
    m, s, j = borrow(f, meta), borrow(f, strings), borrow(f, serialized)
    offset, count = f.cast(read32(f, m, 16), 'usize'), f.cast(read32(f, m, 20), 'usize')
    f.op('buffer.copy_range', [out, j, f.c(0, 'usize'), f.c(0, 'usize'), length(f, j)])
    f.op('buffer.copy_range', [model, s, f.c(0, 'usize'), offset, count])
    end_loans(f, m, s, j); f.j('metadata', *a)

    a = f.block('metadata', owned7); m = borrow(f, a[8])
    values = [f.c(1), f.cast(a[-1], 'u64'), read32(f, m, 20), read32(f, m, 24),
              f.cast(a[3], 'u64'), f.c(0), f.c(0), f.c(0)]
    for index, value in enumerate(values):
        f.call('_cval_store', [a[6], f.c(index * 4), value, f.c(4)])
    end_loans(f, m); f.j('cleanup7', *a[-8:-1], f.c(0, 'u32'))

    for count in (7, 6, 4, 1):
        a = f.block('cleanup' + str(count), ['buffer'] * count + ['u32'])
        cleanup(f, list(reversed(a[:-1])), a[-1])
    status, = f.block('return', ['u32']); f.ret(status); parts.append(f.end())

    f = F(EXPORTS[1], types[:-1], 'u32', alloc=True)
    f.ret(f.call('_bp_run', f.p + [f.c(1, 'u32')], 'u32')); parts.append(f.end())
    f = F(EXPORTS[0], ['readbuf', 'readbuf', 'u32', 'u32', 'mutbuf'], 'u32', alloc=True)
    owners = [allocate(f, f.c(0, 'usize'))[0] for _ in range(2)]
    views = [borrow(f, owner, True) for owner in owners]
    status = f.call('_bp_run', f.p[:4] + views + [f.p[4], f.c(0, 'u32')], 'u32')
    end_loans(f, *views); cleanup(f, owners, status); parts.append(f.end())
    return '\n'.join(parts)


def source():
    names = names_source(); driver = driver_source()
    return HEADER + ''.join(item['source'] for text in (names, driver)
                             for item in split_functions(text.encode(), 'services/bedrock_prepare'))


def abi():
    return dict(schema='pipecat.hia.abi.v1', dependencies=[], core_composition=PROFILE,
                borrowed_exports=[dict(name=name, max_extent=MAX) for name in EXPORTS])


def wire(value):
    return (json.dumps(value, indent=2, sort_keys=True) + '\n').encode()


def ordinary(root, name):
    path = root / name
    if path.is_symlink() or path.resolve() != path or not path.is_relative_to(root):
        raise ValueError('composition input must be an ordinary local file: ' + name)
    return path


def closed_units(source_root=ROOT):
    """Capture original closed source units without raising assembly limits."""
    root = Path(source_root).resolve(strict=True)
    units, inventory = [], {}
    for selected in UNITS:
        visiting, visited, records, bodies = set(), set(), [], []

        def visit(module):
            if not module or any(not NAME.fullmatch(part) for part in module.split('/')):
                raise ValueError('invalid composition module name')
            if module in visiting:
                raise ValueError('cyclic composition source dependency')
            if module in visited:
                return
            if len(visiting) >= 32 or len(visited) >= 128:
                raise ValueError('composition source graph limit')
            visiting.add(module)
            raw = ordinary(root, module + '.hia').read_bytes()
            araw = ordinary(root, module + '.abi.json').read_bytes()
            contract = json.loads(araw, object_pairs_hook=strict_object)
            if contract.get('schema') != 'pipecat.hia.abi.v1' or 'core_composition' in contract:
                raise ValueError('source unit must use the ordinary qualified ABI')
            deps = contract.get('dependencies', [])
            if (not isinstance(deps, list) or len(deps) > 32 or any(not isinstance(x, str) for x in deps)
                    or len(set(deps)) != len(deps)):
                raise ValueError('invalid source dependencies')
            for dependency in deps:
                visit(dependency)
            split_functions(raw, module)
            header, body = raw.decode().split('\n', 1)
            record = dict(module=module, source_sha256=digest(raw), abi_sha256=digest(araw))
            if module in inventory and inventory[module] != record:
                raise ValueError('source changed while capturing units')
            inventory[module] = record; records.append(record); bodies.append((header, body))
            visiting.remove(module); visited.add(module)

        visit(selected)
        raw = ordinary(root, selected + '.hia').read_bytes() if len(records) == 1 else (
            bodies[-1][0] + '\n' + '\n'.join(body.rstrip('\n') for _, body in bodies) + '\n').encode()
        if len(raw) > MAX or len(raw.split(b'\n')) > 16384:
            raise ValueError('original source unit exceeds unchanged assembly limits')
        transformed, audit = rewrite_constants(raw.decode())
        units.append(dict(module=selected, source=raw, transformed=transformed.encode(),
                          constant_audit=audit, inputs=records))
    return units, list(inventory.values())


def plan(source_root=ROOT):
    root = Path(source_root).resolve(strict=True)
    units, inputs = closed_units(root)
    raw = ordinary(root, 'services/bedrock_prepare.hia').read_bytes()
    if raw != source().encode():
        raise ValueError('prepare source differs from its explicit author')
    araw = ordinary(root, 'services/bedrock_prepare.abi.json').read_bytes()
    if araw != wire(abi()):
        raise ValueError('prepare ABI differs from the fixed profile')
    originals, effective, origins = {}, {}, {}
    for unit in units:
        old = split_functions(unit['source'], unit['module'])
        new = split_functions(unit['transformed'], unit['module'])
        if [x['name'] for x in old] != [x['name'] for x in new]:
            raise ValueError('constant transformation changed the function inventory')
        for before, after in zip(old, new, strict=True):
            name = before['name']
            if name in originals and (originals[name]['source'] != before['source'] or effective[name]['source'] != after['source']):
                raise ValueError('conflicting duplicate function: ' + name)
            originals[name], effective[name] = before, after
            origins.setdefault(name, []).append(unit['module'])
            if before['calls'] != after['calls']:
                raise ValueError('constant transformation changed static calls')
    added = split_functions(raw, 'services/bedrock_prepare')
    if [item['name'] for item in added] != REPLACEMENTS + ['_bp_run'] + list(reversed(EXPORTS)):
        raise ValueError('unexpected authored prepare function inventory')
    replacements = []
    for item in added:
        name = item['name']
        if name in REPLACEMENTS:
            if name not in originals:
                raise ValueError('replacement has no original implementation')
            replacements.append(dict(name=name, original_sha256=originals[name]['sha256'],
                                     replacement_sha256=item['sha256']))
        elif name in originals:
            raise ValueError('new function collides with original source')
        effective[name] = item
        origins.setdefault(name, []).append('services/bedrock_prepare')
    for item in effective.values():
        if any(name not in effective for name in item['calls']):
            raise ValueError('unresolved static call in full source inventory: ' + item['name'])
    # Existing JSON visitors have an admitted recursive component. Retain each
    # strongly connected group in one public add transaction; a source-graph
    # cycle is still refused above, while function recursion stays Core policy.
    numbers, low, stack, active, groups = {}, {}, [], set(), []

    def reach(name):
        numbers[name] = low[name] = len(numbers); stack.append(name); active.add(name)
        for callee in effective[name]['calls']:
            if callee not in numbers:
                reach(callee); low[name] = min(low[name], low[callee])
            elif callee in active:
                low[name] = min(low[name], numbers[callee])
        if low[name] == numbers[name]:
            group = []
            while True:
                member = stack.pop(); active.remove(member); group.append(member)
                if member == name: break
            if len(group) > 64:
                raise ValueError('recursive group exceeds public patch transaction limit')
            groups.append(sorted(group))

    for name in EXPORTS:
        if name not in numbers: reach(name)
    selected = [name for group in groups for name in group]
    helpers = [dict(path=name, sha256=digest(ordinary(root, name).read_bytes())) for name in HELPERS]
    inputs.append(dict(module='services/bedrock_prepare', source_sha256=digest(raw), abi_sha256=digest(araw)))
    result = dict(schema='pipecat.hia.checked-core-composition.v1', profile=PROFILE,
                  exports=EXPORTS, base_unit=UNITS[0], source_inputs=inputs, generator_inputs=helpers,
                  source_units=[dict(module=u['module'], inputs=u['inputs'],
                                     source_sha256=digest(u['source']), transformed_sha256=digest(u['transformed']),
                                     source_bytes=len(u['source']), source_lines=len(u['source'].splitlines()),
                                     transformed_bytes=len(u['transformed']), transformed_lines=len(u['transformed'].splitlines()),
                                     removed_constants=len(u['constant_audit']), constant_audit_sha256=digest(wire(u['constant_audit']))) for u in units],
                  replacements=replacements,
                  classifier_tables={'_cval_name': CONTEXT_NAMES, '_rq_name': REQUEST_NAMES},
                  integer_constant_transform='same-type-value-same-block-dominated-operands-v1',
                  function_inventory=[dict(name=name, source_origins=origins[name],
                                           original_sha256=None if name not in originals else originals[name]['sha256'],
                                           effective_sha256=item['sha256'], calls=item['calls'])
                                      for name, item in effective.items()],
                  selected_functions=selected, selected_call_groups=groups, selected_function_count=len(selected),
                  complete_unique_function_count=len(effective), source_sha256=digest(raw))
    return result, units, originals, effective


def input_material(source_root=ROOT):
    root = Path(source_root).resolve(strict=True)
    value, _, _, _ = plan(root)
    material = wire(value)
    saved = ordinary(root, 'services/bedrock_prepare.inputs.json').read_bytes()
    if saved != material:
        raise ValueError('prepare composition plan differs from current source inputs')
    records = value['source_inputs'] + [dict(path=x['path'], sha256=x['sha256'], kind='composition-author')
                                       for x in value['generator_inputs']]
    records += [dict(path='services/bedrock_prepare.inputs.json', sha256=digest(saved), kind='composition-plan')]
    return material, records


def compose_core(source_root=ROOT):
    """Use the pinned parser, verifier and public checked patch API.

    The caller must first select and validate the pinned compiler package.
    There is no source-size limit override and no manually authored Core AST.
    """
    from hepta.hia_agent_assembly import assemble_program, _parse_assembly_document
    from hepta.hia_program import verify_program
    from hepta.hia_program_tools import apply_program_patch, PATCH_SCHEMA_V2
    material, inputs = input_material(source_root)
    value, units, originals, effective = plan(source_root)
    original_units, definitions, unit_receipts = {}, {}, []
    for unit in units:
        original = assemble_program(unit['source'])
        transformed = assemble_program(unit['transformed'])
        original_units[unit['module']] = original
        for definition in transformed.as_dict()['functions']:
            name = definition['name']
            if name in definitions and definitions[name] != definition:
                raise ValueError('transformed Core definition conflict')
            definitions[name] = definition
        unit_receipts.append(dict(module=unit['module'], original_core_sha256=original.sha256,
                                  transformed_core_sha256=transformed.sha256,
                                  original_and_transformed_whole_unit_verified=True))
    # A real independent, closed source unit validates the new recognizers.
    names_source_text = HEADER + originals['_vf_load']['source'] + ''.join(effective[n]['source'] for n in REPLACEMENTS)
    names = assemble_program(names_source_text)
    for definition in names.as_dict()['functions']:
        if definition['name'] in REPLACEMENTS:
            definitions[definition['name']] = definition
    authored = ['_bp_run'] + list(reversed(EXPORTS))
    driver_source_text = HEADER + ''.join(effective[name]['source'] for name in authored)
    # Parsing this actual source grants no admission. It enters the public
    # whole-Core patch gate only after all of its real callees have been added.
    driver = _parse_assembly_document(driver_source_text)
    for definition in driver['functions']:
        definitions[definition['name']] = definition
    base = original_units[value['base_unit']]
    changed = [definitions[fn['name']] for fn in base.as_dict()['functions'] if definitions[fn['name']] != fn]
    patches = []

    def patch(batch, action, policy):
        nonlocal base
        request = dict(schema=PATCH_SCHEMA_V2, expected_sha256=base.sha256, interface_policy=policy,
                       edits=[dict(action=action, function=fn['name'], definition=fn) for fn in batch])
        base, receipt = apply_program_patch(base, request)
        patches.append(dict(request_sha256=digest(wire(request)), functions=[fn['name'] for fn in batch], **receipt))

    for start in range(0, len(changed), 64):
        patch(changed[start:start + 64], 'replace_function', 'preserve')
    present = {fn['name'] for fn in base.as_dict()['functions']}
    batch = []
    for group in value['selected_call_groups']:
        missing = [definitions[name] for name in group if name not in present]
        if missing and len(missing) != len(group):
            raise ValueError('partial recursive group in the verified base')
        if len(batch) + len(missing) > 64:
            patch(batch, 'add_function', 'migrate'); batch = []
        batch.extend(missing)
    if batch:
        patch(batch, 'add_function', 'migrate')
    checked = verify_program(base)
    actual = checked.as_dict()['functions']
    if {fn['name'] for fn in actual} != set(value['selected_functions']):
        raise ValueError('final closed Core inventory differs from selected functions')
    if any(fn != definitions[fn['name']] for fn in actual):
        raise ValueError('public patch changed a selected definition')
    if input_material(source_root) != (material, inputs):
        raise ValueError('composition inputs changed during admission')
    stack, count = [checked.as_dict()], 0
    while stack:
        node = stack.pop(); count += 1
        if isinstance(node, dict): stack.extend(node.values())
        elif isinstance(node, list): stack.extend(node)
    receipt = dict(schema='pipecat.hia.checked-core-composition-result.v1', profile=PROFILE,
                   material_sha256=digest(material), source_inputs=inputs,
                   function_inventory=value['function_inventory'], selected_functions=value['selected_functions'],
                   source_transforms=dict(integer_constants=value['integer_constant_transform'],
                                          names='same-length-ascending-1..8-byte-little-endian-all-chunks-v1',
                                          replacements=value['replacements'], classifier_tables=value['classifier_tables']),
                   source_units=unit_receipts, classifier_core_sha256=names.sha256,
                   classifier_source_sha256=digest(names_source_text.encode()),
                   driver_source_sha256=digest(driver_source_text.encode()), patches=patches,
                   final_core_sha256=checked.sha256, final_core_bytes=len(checked.canonical_bytes),
                   final_core_nodes=count, final_function_count=len(actual),
                   original_and_transformed_units_verified=True, every_patch_whole_core_verified=True,
                   final_whole_core_verified=True, native_module_graph_used=False,
                   private_parser_grants_no_admission=True, compiler_limits_unchanged=True,
                   production_runtime_host_calls=False)
    return checked, receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true'); args = parser.parse_args()
    generated = [(HERE / 'bedrock_prepare.hia', source().encode()),
                 (HERE / 'bedrock_prepare.abi.json', wire(abi()))]
    for path, raw in generated:
        if args.check:
            if not path.is_file() or path.read_bytes() != raw: raise SystemExit('generated source differs: ' + str(path))
        else:
            path.write_bytes(raw)
    path, raw = HERE / 'bedrock_prepare.inputs.json', wire(plan()[0])
    if args.check:
        if not path.is_file() or path.read_bytes() != raw: raise SystemExit('generated source differs: ' + str(path))
    else:
        path.write_bytes(raw)


if __name__ == '__main__':
    main()
