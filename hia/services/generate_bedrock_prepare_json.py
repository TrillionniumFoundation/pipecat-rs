#!/usr/bin/env python3
"""Own raw JSON parsing before the qualified native Prepare transaction."""
from pathlib import Path
import argparse
import json
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / 'protocol'))
from generate_bedrock_admission import F
from generate_json_normalize import allocate, borrow, end_loans
from generate_json_number_format import clear
from bedrock_prepare_constants import rewrite as rewrite_constants
import generate_bedrock_prepare as prepared
from generate_completion_request_json import split_functions

MAX = 1 << 20
BAD, ALLOC, LIMIT, INTERNAL = 0x80001501, 0x80001503, 0x80001504, 0x80001505
EXPORTS = ['pc_bedrock_prepare_json_size', 'pc_bedrock_prepare_json_write']
HEADER = 'hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_prepare_json\n'
PROFILE = 'bedrock_prepare_json_v1'
ENTRY = 'services/bedrock_prepare_json'
AUTHOR = 'services/generate_bedrock_prepare_json.py'
BASE_ENTRY = 'services/bedrock_prepare'
BASE_PLAN = BASE_ENTRY + '.inputs.json'
PLAN = ENTRY + '.inputs.json'


def source():
    parts = [HEADER]
    types = ['readbuf', 'u32', 'mutbuf', 'mutbuf', 'mutbuf', 'u32']
    f = F('_bpj_run', types, 'u32', alloc=True)
    f.br(f.cmp('le', f.p[1], f.c(1, 'u32')), 'initial', f.p,
         'return', [f.c(BAD, 'u32')])
    a = f.block('initial', types)
    meta, ok = allocate(f, f.c(16, 'usize'))
    f.br(ok, 'measure', a + [meta], 'cleanup1', [meta, f.c(ALLOC, 'u32')])

    a = f.block('measure', types + ['buffer'])
    m = borrow(f, a[-1], True)
    status = f.call('pc_json_forest_size', [a[0], m], 'u32'); end_loans(f, m)
    f.br(f.cmp('eq', status, f.c(0, 'u32')), 'allocate', a,
         'cleanup1', [a[-1], status])

    a = f.block('allocate', types + ['buffer'])
    m = borrow(f, a[-1])
    sizes = [f.cast(f.call('_vf_load', [m, f.c(at, 'usize'), f.c(4, 'usize')]), 'usize')
             for at in (4, 8)]
    end_loans(f, m)
    nodes, nok = allocate(f, sizes[0]); strings, pok = allocate(f, sizes[1])
    f.br(f.both(nok, pok), 'parse', a + [nodes, strings],
         'cleanup3', [a[-1], nodes, strings, f.c(ALLOC, 'u32')])

    a = f.block('parse', types + ['buffer'] * 3)
    m, n, p = [borrow(f, owner, True) for owner in a[-3:]]
    status = f.call('pc_json_forest_parse', [a[0], n, p, m], 'u32'); end_loans(f, m, n, p)
    f.br(f.cmp('eq', status, f.c(0, 'u32')), 'prepare', a[1:],
         'cleanup3', a[-3:] + [status])

    stream, out, model, public_meta, writing, meta, nodes, strings = f.block(
        'prepare', types[1:] + ['buffer'] * 3)
    n, p = borrow(f, nodes), borrow(f, strings)
    status = f.call('_bp_run', [n, p, f.c(0, 'u32'), stream, out, model, public_meta, writing], 'u32')
    end_loans(f, n, p)
    f.j('cleanup3', meta, nodes, strings, status)

    for count in (3, 1):
        a = f.block('cleanup' + str(count), ['buffer'] * count + ['u32'])
        for owner in reversed(a[:-1]): clear(f, owner)
        f.j('return', a[-1])
    status, = f.block('return', ['u32'])
    is_alloc = f.either(f.cmp('eq', status, f.c(0x80000b02, 'u32')),
                       f.cmp('eq', status, f.c(0x80001403, 'u32')))
    is_limit = f.either(f.cmp('eq', status, f.c(0x80000b03, 'u32')),
                       f.cmp('eq', status, f.c(0x80001404, 'u32')))
    result = f.sel(is_alloc, f.c(ALLOC, 'u32'), status, 'u32')
    result = f.sel(is_limit, f.c(LIMIT, 'u32'), result, 'u32')
    result = f.sel(f.cmp('eq', status, f.c(0x80000b01, 'u32')), f.c(INTERNAL, 'u32'), result, 'u32')
    f.ret(result); parts.append(f.end())

    f = F(EXPORTS[1], types[:-1], 'u32', alloc=True)
    f.ret(f.call('_bpj_run', f.p + [f.c(1, 'u32')], 'u32')); parts.append(f.end())
    f = F(EXPORTS[0], ['readbuf', 'u32', 'mutbuf'], 'u32', alloc=True)
    owners = [allocate(f, f.c(0, 'usize'))[0] for _ in range(2)]
    views = [borrow(f, owner, True) for owner in owners]
    status = f.call('_bpj_run', f.p[:2] + views + [f.p[2], f.c(0, 'u32')], 'u32')
    end_loans(f, *views)
    for owner in owners: clear(f, owner)
    f.ret(status); parts.append(f.end())
    return '\n'.join(parts)


def abi():
    return dict(schema='pipecat.hia.abi.v1', dependencies=[], core_composition=PROFILE,
                borrowed_exports=[dict(name=name, max_extent=MAX) for name in EXPORTS])


def wire(value):
    return (json.dumps(value, indent=2, sort_keys=True) + '\n').encode()


def plan(source_root=ROOT):
    root = Path(source_root).resolve(strict=True)
    base_material, base_inputs = prepared.input_material(root)
    base = json.loads(base_material)
    raw = prepared.ordinary(root, ENTRY + '.hia').read_bytes()
    araw = prepared.ordinary(root, ENTRY + '.abi.json').read_bytes()
    if raw != source().encode() or araw != wire(abi()):
        raise ValueError('raw Prepare source or ABI differs from its fixed author')
    transformed, audit = rewrite_constants(raw.decode())
    effective = transformed.encode()
    old = split_functions(raw, ENTRY)
    new = split_functions(effective, ENTRY)
    names = ['_bpj_run'] + list(reversed(EXPORTS))
    if [x['name'] for x in old] != names or [x['name'] for x in new] != names:
        raise ValueError('raw Prepare driver function inventory changed')
    inventory = {x['name']: x for x in base['function_inventory']}
    if any(name in inventory for name in names):
        raise ValueError('raw Prepare function collides with its verified base')
    available = set(base['selected_functions']) | set(names)
    if any(x['calls'] != y['calls'] for x, y in zip(old, new, strict=True)):
        raise ValueError('raw Prepare constant pass changed calls')
    if any(name not in available for x in new for name in x['calls']):
        raise ValueError('raw Prepare driver has an unresolved static call')
    added = [dict(name=x['name'], source_origins=[ENTRY], original_sha256=x['sha256'],
                  effective_sha256=y['sha256'], calls=y['calls'])
             for x, y in zip(old, new, strict=True)]
    module_input = dict(module=ENTRY, source_sha256=prepared.digest(raw), abi_sha256=prepared.digest(araw))
    author_input = dict(path=AUTHOR, sha256=prepared.digest(prepared.ordinary(root, AUTHOR).read_bytes()))
    result = dict(schema='pipecat.hia.checked-core-composition.v1', profile=PROFILE,
                  exports=EXPORTS, base_unit=BASE_ENTRY,
                  base_composition=dict(profile=prepared.PROFILE, module=BASE_ENTRY, plan=BASE_PLAN,
                                        material_sha256=prepared.digest(base_material), inputs=base_inputs),
                  source_inputs=base['source_inputs'] + [module_input],
                  generator_inputs=base['generator_inputs'] + [author_input],
                  source_sha256=prepared.digest(raw), source_units=base['source_units'],
                  driver=dict(source_sha256=prepared.digest(raw), effective_sha256=prepared.digest(effective),
                              source_bytes=len(raw), source_lines=len(raw.splitlines()),
                              effective_bytes=len(effective), effective_lines=len(effective.splitlines()),
                              removed_constants=len(audit), constant_audit_sha256=prepared.digest(wire(audit))),
                  integer_constant_transform='same-type-value-same-block-dominated-operands-v1',
                  base_definition_policy='preserve-all-verified-functions-byte-for-byte',
                  function_inventory=base['function_inventory'] + added,
                  selected_functions=base['selected_functions'] + names,
                  selected_function_count=len(base['selected_functions']) + len(names),
                  closure_roots=base['exports'] + EXPORTS,
                  complete_unique_function_count=len(base['function_inventory']) + len(names))
    return result, raw, effective, audit


def input_material(source_root=ROOT):
    root = Path(source_root).resolve(strict=True)
    value, _, _, _ = plan(root)
    material = wire(value)
    if prepared.ordinary(root, PLAN).read_bytes() != material:
        raise ValueError('raw Prepare composition plan differs from current source inputs')
    author = value['generator_inputs'][-1]
    records = value['base_composition']['inputs'] + [value['source_inputs'][-1],
               dict(path=author['path'], sha256=author['sha256'], kind='composition-author'),
               dict(path=PLAN, sha256=prepared.digest(material), kind='composition-plan')]
    return material, records


def compose_core(source_root=ROOT):
    """Extend a freshly source-verified Prepare Core with actual parsed HIA."""
    from hepta.hia_agent_assembly import _parse_assembly_document
    from hepta.hia_program import verify_program
    from hepta.hia_program_tools import apply_program_patch, PATCH_SCHEMA_V2
    material, inputs = input_material(source_root)
    value, raw, effective, audit = plan(source_root)
    base, base_receipt = prepared.compose_core(source_root)
    if (base_receipt['material_sha256'] != value['base_composition']['material_sha256']
            or base_receipt['source_inputs'] != value['base_composition']['inputs']):
        raise ValueError('raw Prepare base composition identity changed')
    before = base.as_dict()['functions']
    original = _parse_assembly_document(raw.decode())
    rewritten = _parse_assembly_document(effective.decode())
    patches = []

    def patch(current, definitions, action, policy):
        request = dict(schema=PATCH_SCHEMA_V2, expected_sha256=current.sha256, interface_policy=policy,
                       edits=[dict(action=action, function=x['name'], definition=x) for x in definitions])
        checked, receipt = apply_program_patch(current, request)
        patches.append(dict(request_sha256=prepared.digest(wire(request)),
                            functions=[x['name'] for x in definitions], **receipt))
        return checked

    # This parse grants no admission. The real original source enters the public
    # complete-Core gate, including all owner, effect and resource checks.
    checked = patch(base, original['functions'], 'add_function', 'migrate')
    original_core_sha256 = checked.sha256
    changed = [y for x, y in zip(original['functions'], rewritten['functions'], strict=True) if x != y]
    if changed:
        checked = patch(checked, changed, 'replace_function', 'preserve')
    checked = verify_program(checked)
    functions = checked.as_dict()['functions']
    expected = {x['name']: x for x in before + rewritten['functions']}
    if ({x['name'] for x in functions} != set(value['selected_functions'])
            or any(x != expected[x['name']] for x in functions)):
        raise ValueError('raw Prepare changed a base or newly parsed definition')
    if input_material(source_root) != (material, inputs):
        raise ValueError('raw Prepare composition inputs changed during admission')
    stack, count = [checked.as_dict()], 0
    while stack:
        node = stack.pop(); count += 1
        if isinstance(node, dict): stack.extend(node.values())
        elif isinstance(node, list): stack.extend(node)
    receipt = dict(schema='pipecat.hia.checked-core-composition-result.v1', profile=PROFILE,
                   material_sha256=prepared.digest(material), source_inputs=inputs,
                   base_composition=base_receipt, base_core_sha256=base.sha256,
                   base_definitions_unchanged=True, original_driver_core_sha256=original_core_sha256,
                   driver_source_sha256=prepared.digest(raw), driver_effective_sha256=prepared.digest(effective),
                   driver_constant_audit=audit, function_inventory=value['function_inventory'],
                   selected_functions=value['selected_functions'], patches=patches,
                   final_core_sha256=checked.sha256, final_core_bytes=len(checked.canonical_bytes),
                   final_core_nodes=count, final_function_count=len(functions),
                   original_and_transformed_driver_whole_core_verified=True,
                   every_patch_whole_core_verified=True, final_whole_core_verified=True,
                   private_parser_grants_no_admission=True, compiler_limits_unchanged=True,
                   native_module_graph_used=False, production_runtime_host_calls=False)
    return checked, receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true'); args = parser.parse_args()
    for path, raw in [(HERE / 'bedrock_prepare_json.hia', source().encode()),
                      (HERE / 'bedrock_prepare_json.abi.json', wire(abi()))]:
        if args.check:
            if not path.is_file() or path.read_bytes() != raw:
                raise SystemExit('generated source differs: ' + str(path))
        else: path.write_bytes(raw)
    path, raw = HERE / 'bedrock_prepare_json.inputs.json', wire(plan()[0])
    if args.check:
        if not path.is_file() or path.read_bytes() != raw:
            raise SystemExit('generated raw Prepare composition plan differs: ' + str(path))
    else: path.write_bytes(raw)


if __name__ == '__main__':
    main()
