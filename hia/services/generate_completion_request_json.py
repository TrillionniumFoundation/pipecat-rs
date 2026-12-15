#!/usr/bin/env python3
"""Publish caller-owned JSON Value storage and a typed CompletionRequest view."""
from pathlib import Path
import argparse, hashlib, json, re, sys
HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / 'protocol'))
from generate_json_normalize import F, allocate, borrow, cleanup, end_loans

MAX = 1 << 20
ALLOC, SMALL = 0x80001101, 0x80001102
EXPORTS = ['pc_completion_request_json_size', 'pc_completion_request_json_extract']
NAME = re.compile(r'[A-Za-z_][A-Za-z_0-9]*')
HEADER = re.compile(r'hia-asm\.v1 hepta\.hia\.program\.v8 [A-Za-z_][A-Za-z_0-9]*')
FUNCTION = re.compile(r'^fn ([A-Za-z_][A-Za-z_0-9]*)\([^\n]*\n[\s\S]*?^end\n', re.M)
CALL = re.compile(r'  (?:[A-Za-z_][A-Za-z_0-9]*:[A-Za-z_][A-Za-z_0-9]*|_) = call\(([A-Za-z_0-9,]*)\) (\{.*\})')

def load_u32(f, data, offset):
    return f.cast(f.call('_vf_load', [data, f.c(offset, 'usize'), f.c(4, 'usize')]), 'usize')

def wrapper_source():
    parts = ['hia-asm.v1 hepta.hia.program.v8 pipecat_completion_request_json\n']
    types = ['readbuf', 'mutbuf', 'mutbuf', 'mutbuf', 'mutbuf', 'u32']
    f = F('_crj_drive', types, 'u32', alloc=True)
    parser_meta, ok = allocate(f, f.c(16, 'usize'))
    f.br(ok, 'measure', f.p + [parser_meta], 'parser_cleanup', [parser_meta, f.c(ALLOC, 'u32')])

    a = f.block('measure', types + ['buffer']); parser_meta = a[-1]
    m = borrow(f, parser_meta, True)
    status = f.call('pc_json_forest_size', [a[0], m], 'u32'); end_loans(f, m)
    f.br(f.cmp('eq', status, f.c(0, 'u32')), 'allocate', a, 'parser_cleanup', [parser_meta, status])

    a = f.block('allocate', types + ['buffer']); parser_meta = a[-1]
    m = borrow(f, parser_meta)
    node_bytes, pool_bytes = load_u32(f, m, 4), load_u32(f, m, 8); end_loans(f, m)
    nodes, nok = allocate(f, node_bytes); pool, pok = allocate(f, pool_bytes)
    fields, fok = allocate(f, f.c(128, 'usize')); request_meta, rok = allocate(f, f.c(16, 'usize'))
    owners = [parser_meta, nodes, pool, fields, request_meta]
    ready = f.both(f.both(nok, pok), f.both(fok, rok))
    f.br(ready, 'parse', a + owners[1:], 'all_cleanup', owners + [f.c(ALLOC, 'u32')])
    owned_types = types + ['buffer'] * 5

    a = f.block('parse', owned_types); parser_meta, nodes, pool, fields, request_meta = a[-5:]
    n, p, m = [borrow(f, owner, True) for owner in (nodes, pool, parser_meta)]
    status = f.call('pc_json_forest_parse', [a[0], n, p, m], 'u32'); end_loans(f, n, p, m)
    f.br(f.cmp('eq', status, f.c(0, 'u32')), 'request', a, 'all_cleanup', a[-5:] + [status])

    a = f.block('request', owned_types); parser_meta, nodes, pool, fields, request_meta = a[-5:]
    n, p = borrow(f, nodes), borrow(f, pool)
    d, m = borrow(f, fields, True), borrow(f, request_meta, True)
    status = f.call('pc_completion_request_value_extract', [n, p, f.c(0, 'u32'), d, m], 'u32')
    end_loans(f, n, p, d, m)
    f.br(f.cmp('eq', status, f.c(0, 'u32')), 'capacity', a, 'all_cleanup', a[-5:] + [status])

    a = f.block('capacity', owned_types); parser_meta, nodes, pool, fields, request_meta = a[-5:]
    ready = f.cmp('ge', f.op('buffer.len', [a[4]], 'usize'), f.c(32, 'usize'))
    n, p = borrow(f, nodes), borrow(f, pool)
    fit = f.cmp('ge', f.op('buffer.len', [a[3]], 'usize'), f.c(128, 'usize'))
    for caller, private in ((a[1], n), (a[2], p)):
        fit = f.both(fit, f.cmp('ge', f.op('buffer.len', [caller], 'usize'), f.op('buffer.len', [private], 'usize')))
    end_loans(f, n, p)
    ready = f.both(ready, f.either(f.cmp('eq', a[5], f.c(0, 'u32')), fit))
    f.br(ready, 'mode', a, 'all_cleanup', a[-5:] + [f.c(SMALL, 'u32')])

    a = f.block('mode', owned_types)
    f.br(f.cmp('eq', a[5], f.c(0, 'u32')), 'metadata', a, 'copy', a)
    a = f.block('copy', owned_types)
    n, p, d = [borrow(f, owner) for owner in a[-4:-1]]
    # Fallible calls and all capacity checks precede the first public write.
    # Indices/spans refer to identical caller-owned forest/string bytes.
    for caller, private in ((a[1], n), (a[2], p), (a[3], d)):
        f.op('buffer.copy_range', [caller, private, f.c(0, 'usize'), f.c(0, 'usize'), f.op('buffer.len', [private], 'usize')])
    end_loans(f, n, p, d); f.j('metadata', *a)

    a = f.block('metadata', owned_types); parser_meta, nodes, pool, fields, request_meta = a[-5:]
    m, r = borrow(f, parser_meta), borrow(f, request_meta)
    values = [f.c(1), *[f.cast(load_u32(f, m, at), 'u64') for at in (0, 4, 8)],
              *[f.cast(load_u32(f, r, at), 'u64') for at in (4, 8, 12)], f.c(128)]
    for index, value in enumerate(values):
        f.call('_cval_store', [a[4], f.c(index * 4), value, f.c(4)])
    end_loans(f, m, r); f.j('all_cleanup', *a[-5:], f.c(0, 'u32'))

    a = f.block('all_cleanup', ['buffer'] * 5 + ['u32']); cleanup(f, a[:-1], a[-1])
    owner, status = f.block('parser_cleanup', ['buffer', 'u32']); cleanup(f, [owner], status)
    parts.append(f.end())

    f = F(EXPORTS[1], types[:-1], 'u32', alloc=True)
    f.ret(f.call('_crj_drive', f.p + [f.c(1, 'u32')], 'u32')); parts.append(f.end())
    f = F(EXPORTS[0], ['readbuf', 'mutbuf'], 'u32', alloc=True)
    source, metadata = f.p; owners = []
    # Empty owners provide distinct internal views without allocator requests.
    for _ in range(3):
        owner, ok = allocate(f, f.c(0, 'usize')); owners.append(owner)
    views = [borrow(f, owner, True) for owner in owners]
    result = f.call('_crj_drive', [source, *views, metadata, f.c(0, 'u32')], 'u32')
    end_loans(f, *views); cleanup(f, owners, result); parts.append(f.end())
    return '\n'.join(parts)

def digest(raw):
    return hashlib.sha256(raw).hexdigest()

def strict_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result: raise ValueError('duplicate JSON metadata key: ' + key)
        result[key] = value
    return result

def split_functions(raw, module):
    text = raw.decode('utf-8')
    if '\r' in text: raise ValueError('noncanonical source newlines: ' + module)
    lines = text.splitlines()
    if not lines or not HEADER.fullmatch(lines[0]): raise ValueError('expected Core v8 source: ' + module)
    body = text[len(lines[0]) + 1:]
    functions, remainder, position = [], [], 0
    for match in FUNCTION.finditer(body):
        remainder.append(body[position:match.start()]); position = match.end()
        name, source = match.group(1), match.group(0)
        if any(line.startswith(('fn ', 'hia-asm.')) for line in source.splitlines()[1:]):
            raise ValueError('nested or unparsed function definition: ' + name)
        calls = []
        for line in source.splitlines():
            if re.search(r'=\s*[A-Za-z_.]*call[A-Za-z_.]*\s*\(', line):
                call = CALL.fullmatch(line)
                if call is None: raise ValueError('unparsed call instruction in ' + name + ': ' + line)
                meta = json.loads(call.group(2), object_pairs_hook=strict_object)
                if set(meta) != {'function'} or not isinstance(meta['function'], str) or not NAME.fullmatch(meta['function']):
                    raise ValueError('ambiguous static call in ' + name)
                calls.append(meta['function'])
        functions.append(dict(name=name, module=module, source=source,
                              sha256=digest(source.encode()), calls=sorted(set(calls))))
    remainder.append(body[position:])
    if ''.join(remainder).strip() or not functions: raise ValueError('unparsed source outside functions: ' + module)
    return functions

def compose(source_root=ROOT, wrapper=None):
    root = Path(source_root).resolve(strict=True)
    records, functions, visiting, visited = [], [], set(), set()
    def visit(module):
        if not module or any(not NAME.fullmatch(part) for part in module.split('/')):
            raise ValueError('invalid source module: ' + str(module))
        if module in visiting: raise ValueError('cyclic module composition: ' + module)
        if module in visited: return
        if len(visiting) >= 32 or len(visited) >= 128: raise ValueError('module composition exceeds graph limit')
        visiting.add(module)
        source, abi = root / (module + '.hia'), root / (module + '.abi.json')
        for path in (source, abi):
            if path.is_symlink() or path.resolve() != path or not path.is_relative_to(root):
                raise ValueError('source composition needs ordinary local files: ' + str(path))
        raw, abi_raw = source.read_bytes(), abi.read_bytes()
        contract = json.loads(abi_raw, object_pairs_hook=strict_object)
        if contract.get('schema') != 'pipecat.hia.abi.v1': raise ValueError('unsupported source ABI: ' + module)
        deps = contract.get('dependencies', [])
        if not isinstance(deps, list) or len(deps) > 32 or any(not isinstance(dep, str) for dep in deps) or len(set(deps)) != len(deps):
            raise ValueError('invalid source dependencies: ' + module)
        for dep in deps: visit(dep)
        selected = split_functions(raw, module)
        records.append(dict(module=module, source_sha256=digest(raw), abi_sha256=digest(abi_raw),
                            functions=[item['name'] for item in selected]))
        functions.extend(selected); visiting.remove(module); visited.add(module)
    for module in ('protocol/json_forest', 'services/completion_request_value'): visit(module)
    functions.extend(split_functions((wrapper_source() if wrapper is None else wrapper).encode(), 'services/completion_request_json'))
    by_name = {}
    for item in functions:
        if item['name'] in by_name: raise ValueError('duplicate function definition: ' + item['name'])
        by_name[item['name']] = item
    for item in functions:
        for callee in item['calls']:
            if callee not in by_name: raise ValueError('unresolved static call: ' + item['name'] + ' -> ' + callee)
    reached = set()
    def reach(name):
        if name not in by_name: raise ValueError('unresolved public export: ' + name)
        if name in reached: return
        reached.add(name)
        for callee in by_name[name]['calls']: reach(callee)
    for name in EXPORTS: reach(name)
    selected = [item for item in functions if item['name'] in reached]
    source = 'hia-asm.v1 hepta.hia.program.v8 pipecat_completion_request_json\n' + ''.join(item['source'] for item in selected)
    inventory = [{key:item[key] for key in ('name', 'module', 'sha256', 'calls')} for item in functions]
    manifest = dict(schema='pipecat.hia.static-function-composition.v1', exports=EXPORTS,
                    source_inputs=records, function_inventory=inventory,
                    selected_functions=[item['name'] for item in selected],
                    imported_function_transform='none', complete_union_functions=len(functions),
                    selected_function_count=len(selected), assembled_lines=len(source.splitlines()),
                    assembled_bytes=len(source.encode()), source_sha256=digest(source.encode()))
    if len(source.encode()) > MAX or len(source.splitlines()) > 16384:
        raise ValueError('static composition exceeds unchanged assembly budget: ' + str(manifest['assembled_lines']))
    return source, manifest

def main():
    parser = argparse.ArgumentParser(description=__doc__); parser.add_argument('--check', action='store_true'); args = parser.parse_args()
    source, manifest = compose()
    abi = dict(schema='pipecat.hia.abi.v1', dependencies=[],
               borrowed_exports=[dict(name=name, max_extent=MAX) for name in EXPORTS])
    for path, text in [(HERE / 'completion_request_json.hia', source),
                       (HERE / 'completion_request_json.abi.json', json.dumps(abi, indent=2) + '\n'),
                       (HERE / 'completion_request_json.inputs.json', json.dumps(manifest, indent=2) + '\n')]:
        if args.check:
            if not path.is_file() or path.read_text() != text: raise SystemExit('generated source differs: ' + str(path))
        else: path.write_text(text)

if __name__ == '__main__': main()
