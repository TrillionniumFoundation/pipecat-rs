#!/usr/bin/env python3
"""Independent bounded review of the prepare-only integer constant rewrite.

This is a structural check on two separately verified Core programs, not a new
compiler admission rule or a general behavior-equivalence proof. It normalizes
only verified, pure integer constants to typed literal operands. All remaining
operations, metadata, interfaces, blocks and terminators must compare exactly.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
UNITS = ['services/bedrock_admission', 'services/bedrock_body', 'protocol/value_json']
INTEGER_TYPES = {'u8', 'u16', 'u32', 'u64', 'usize', 'i8', 'i16', 'i32', 'i64', 'isize'}


def wire(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def integer(op):
    if op['op'] != 'const' or len(op['out']) != 1 or op['out'][0]['type'] not in INTEGER_TYPES:
        return None
    if op['args'] or set(op['attrs']) != {'value'} or type(op['attrs']['value']) is not int:
        raise AssertionError('integer constant was not admitted in the expected canonical form')
    return op['out'][0]['name'], op['out'][0]['type'], op['attrs']['value']


def normalized(document):
    result = copy.deepcopy(document)
    removed = 0
    for function in result['functions']:
        for block in function['blocks']:
            literals, remaining = {}, []

            def operand(name):
                if name not in literals:
                    return name
                typ, value = literals[name]
                return {'verified_integer_literal': {'type': typ, 'value': value}}

            for op in block['ops']:
                item = integer(op)
                if item is not None:
                    name, typ, value = item
                    if name in literals:
                        raise AssertionError('duplicate verified constant definition')
                    literals[name] = (typ, value)
                    removed += 1
                else:
                    op['args'] = [operand(name) for name in op['args']]
                    remaining.append(op)
            block['ops'] = remaining
            term = block['term']
            if term['op'] == 'jump':
                term['args'] = [operand(name) for name in term['args']]
            elif term['op'] == 'branch':
                term['cond'] = operand(term['cond'])
                for edge in ['then', 'else']:
                    term[edge]['args'] = [operand(name) for name in term[edge]['args']]
            elif term['op'] == 'ret':
                term['values'] = [operand(name) for name in term['values']]
            elif term['op'] != 'trap':
                raise AssertionError('review has not accounted for this terminator')
    return result, removed


def constant_inventory(document):
    result = {}
    for function in document['functions']:
        for block in function['blocks']:
            for order, op in enumerate(block['ops']):
                item = integer(op)
                if item is not None:
                    name, typ, value = item
                    key = (function['name'], block['id'], name)
                    if key in result:
                        raise AssertionError('duplicate constant inventory key')
                    result[key] = (typ, value, order)
    return result


def compare(assemble, rewrite, source):
    transformed, audit = rewrite(source.decode())
    old = assemble(source)
    new = assemble(transformed)
    before, after = old.as_dict(), new.as_dict()
    left, left_count = normalized(before)
    right, right_count = normalized(after)
    if wire(left) != wire(right):
        raise AssertionError('a nonconstant operation, interface, attribute or control edge changed')
    original_constants = constant_inventory(before)
    final_constants = constant_inventory(after)
    missing = original_constants.keys() - final_constants.keys()
    if final_constants.keys() - original_constants.keys():
        raise AssertionError('rewrite introduced an integer constant')
    for key in final_constants:
        if final_constants[key][:2] != original_constants[key][:2]:
            raise AssertionError('retained integer value or type changed')
    audited = set()
    for row in audit:
        key = (row['function'], row['block'], row['removed'])
        kept = (row['function'], row['block'], row['retained'])
        if key in audited or key not in missing or kept not in final_constants:
            raise AssertionError('audit does not name one actual deletion and a retained constant')
        expected = (row['type'], row['value'])
        if original_constants[key][:2] != expected or original_constants[kept][:2] != expected:
            raise AssertionError('audit type/value differs from the verified Core')
        if original_constants[kept][2] >= original_constants[key][2]:
            raise AssertionError('retained constant does not dominate the removed definition')
        line = source.decode().splitlines()[row['line'] - 1]
        if not line.startswith('  ' + row['removed'] + ':' + row['type'] + ' = const() '):
            raise AssertionError('audit source line does not identify the removed definition')
        audited.add(key)
    if audited != missing or left_count - right_count != len(audit):
        raise AssertionError('audit does not cover the exact set of removed constants')
    return dict(original_source_sha256=digest(source), transformed_source_sha256=digest(transformed.encode()),
                original_core_sha256=old.sha256, transformed_core_sha256=new.sha256,
                normalized_core_sha256=digest(wire(left)), audit_sha256=digest(wire(audit)),
                original_integer_constants=left_count, transformed_integer_constants=right_count,
                removed_integer_constants=len(audit), functions=len(before['functions']),
                original_and_transformed_whole_units_verified=True,
                nonconstant_operations_metadata_interfaces_and_edges_identical=True)


COLLISIONS = '''hia-asm.v1 hepta.hia.program.v8 constant_review
fn callee(x:u64) -> (u64) effects() entry(entry)
block entry(x:u64)
  ret(x)
end
fn exercise() -> (u64) effects() entry(entry)
block entry()
  first:u64 = const() {"value":7}
  callee:u64 = const() {"value":7}
  small:u32 = const() {"value":7}
  truth:bool = const() {"value":true}
  truth_again:bool = const() {"value":true}
  called:u64 = call(callee) {"function":"callee"}
  branch truth callee(callee) other(first)
block callee(incoming:u64)
  retained:u64 = const() {"value":7}
  dropped:u64 = const() {"value":7}
  total:u64 = int.add.wrap(incoming,dropped)
  ret(total)
block other(other_incoming:u64)
  fresh:u64 = const() {"value":7}
  fresh_duplicate:u64 = const() {"value":7}
  jump finish(fresh_duplicate)
block finish(result:u64)
  ret(result)
end
'''


def controls(assemble, rewrite):
    transformed, audit = rewrite(COLLISIONS)
    exact = [
        '  called:u64 = call(first) {"function":"callee"}',
        '  branch truth callee(first) other(first)',
        'block callee(incoming:u64)',
        '  small:u32 = const() {"value":7}',
        '  truth_again:bool = const() {"value":true}',
        '  retained:u64 = const() {"value":7}',
        '  fresh:u64 = const() {"value":7}',
        '  jump finish(fresh)',
    ]
    if len(audit) != 3 or any(line not in transformed.splitlines() for line in exact):
        raise AssertionError('type, metadata, target-name or block-boundary control failed')
    collision = compare(assemble, rewrite, COLLISIONS.encode())
    rows = ['hia-asm.v1 hepta.hia.program.v8 integer_boundaries',
            'fn bounds() -> (u64) effects() entry(entry)', 'block entry()']
    for index, typ in enumerate(sorted(INTEGER_TYPES)):
        bits = 64 if typ.endswith('size') else int(typ[1:])
        signed = typ.startswith('i')
        low = -(1 << (bits - 1)) if signed else 0
        high = (1 << (bits - 1)) - 1 if signed else (1 << bits) - 1
        for edge, value in [('low', low), ('high', high)]:
            for copy_index in [0, 1]:
                rows.append(f'  n{index}_{edge}_{copy_index}:{typ} = const() {{"value":{value}}}')
    rows.extend(['  result:u64 = const() {"value":0}', '  ret(result)', 'end'])
    boundaries = compare(assemble, rewrite, ('\n'.join(rows) + '\n').encode())
    base = '''hia-asm.v1 hepta.hia.program.v8 refused_control
fn example() -> (u64) effects() entry(entry)
block entry()
  first:u64 = const() {"value":7}
  second:u64 = const() {"value":7}
  ret(second)
end
'''
    negatives = {
        'missing_lf': base[:-1],
        'crlf': base.replace('\n', '\r\n'),
        'unknown_schema': base.replace('program.v8', 'program.v7'),
        'duplicate_ssa': base.replace('second:u64', 'first:u64'),
        'forward_reference': base.replace('  first:u64 = const()', '  missing:u64 = int.add.wrap(later,later)\n  first:u64 = const()'),
        'out_of_range_unsigned': base.replace('"value":7', '"value":-1', 1),
        'out_of_range_u8': base.replace('first:u64 = const() {"value":7}', 'first:u8 = const() {"value":256}'),
        'integer_from_boolean': base.replace('"value":7', '"value":true', 1),
        'duplicate_json_key': base.replace('{"value":7}', '{"value":7,"value":7}', 1),
        'extra_const_attribute': base.replace('{"value":7}', '{"value":7,"extra":0}', 1),
        'integer_with_operands': base.replace('second:u64 = const()', 'second:u64 = const(first)'),
        'missing_terminator': base.replace('  ret(second)\n', ''),
        'after_terminator': base.replace('end\n', '  extra:u64 = const() {"value":7}\nend\n'),
        'unparsed_instruction': base.replace('  ret(second)', '  unexpected second'),
        'cross_block_reference': base.replace('  ret(second)', '  jump next()\nblock next()\n  ret(second)'),
        'integer_branch_condition': base.replace('  ret(second)', '  branch first yes() no()'),
    }
    for name, source in negatives.items():
        try:
            rewrite(source)
        except (ValueError, TypeError):
            pass
        else:
            raise AssertionError('malformed control was accepted: ' + name)
    return dict(collision_control=collision, typed_integer_boundaries=boundaries,
                rejected_controls=list(negatives), rejected_control_count=len(negatives),
                operation_metadata_and_target_collision_controls=len(exact))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--hepta', type=Path, required=True)
    parser.add_argument('--report', type=Path, required=True)
    args = parser.parse_args()
    if args.report.exists():
        parser.error('report must be a new file')
    started = time.monotonic()
    compiler = args.hepta.resolve(strict=True)
    spec = importlib.util.spec_from_file_location('independent_prepare_build', ROOT / 'hia/tools/build.py')
    build = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(build)
    identity = build.check_toolchain(compiler, ROOT / 'hia/toolchain.lock.json')
    sys.path[:0] = [str(compiler), str(ROOT / 'hia/services')]
    from hepta.hia_agent_assembly import assemble_program
    from bedrock_prepare_constants import rewrite
    files = [Path(__file__), ROOT / 'hia/tools/build.py', ROOT / 'hia/toolchain.lock.json',
             ROOT / 'hia/services/bedrock_prepare_constants.py',
             ROOT / 'hia/services/generate_completion_request_json.py']
    sources = {str(path): digest(path.read_bytes()) for path in files}
    units = []
    for module in UNITS:
        source, inputs = build.module_inputs(ROOT / 'hia' / (module + '.hia'), ROOT / 'hia')
        observation = compare(assemble_program, rewrite, source)
        observation.update(module=module, source_inputs=inputs)
        units.append(observation)
        for item in inputs:
            for suffix, field in [('.hia', 'source_sha256'), ('.abi.json', 'abi_sha256')]:
                sources[str(ROOT / 'hia' / (item['module'] + suffix))] = item[field]
    negative = controls(assemble_program, rewrite)
    for path, expected in sources.items():
        if digest(Path(path).read_bytes()) != expected:
            raise AssertionError('source changed during review: ' + path)
    if build.check_toolchain(compiler, ROOT / 'hia/toolchain.lock.json') != identity:
        raise AssertionError('compiler identity changed during review')
    report = dict(schema='pipecat.hia.bedrock-prepare-constant-review.v1', status='PASS',
                  compiler=identity, sources=sources, units=units, controls=negative,
                  production_sources_modified=False, compiler_limits_unchanged=True,
                  whole_prepare_behavior_equivalence_proved=False, native_executed=False,
                  elapsed_seconds=time.monotonic() - started)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, sort_keys=True, indent=2) + '\n')
    print(json.dumps(dict(status='PASS', units=len(units),
                         removed_constants=[unit['removed_integer_constants'] for unit in units],
                         refused_controls=negative['rejected_control_count'],
                         elapsed_seconds=report['elapsed_seconds']), sort_keys=True), flush=True)


if __name__ == '__main__':
    main()
