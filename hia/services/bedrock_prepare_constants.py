"""Narrow source transformation used only by the checked prepare composition.

Delete repeated same-type integer constants within one block and rewrite only
later operand uses. This is not a compiler pass or a semantic admission API.
Both original and transformed closed units must pass the pinned whole verifier.
"""
import json
import re
from generate_completion_request_json import strict_object

N = r'[A-Za-z_][A-Za-z_0-9]*'
FUNCTION = re.compile(rf'fn ({N})\(([^()]*)\) -> \(([^()]*)\) effects\(([^()]*)\) entry\(({N})\)(?: return_loans\(([^()]*)\))?')
BLOCK = re.compile(rf'block ({N})\(([^()]*)\)')
OP = re.compile(rf'  (?P<lhs>[^=]+) = (?P<opcode>{N}(?:\.{N})*)\((?P<args>[^()]*)\)(?: (?P<meta>\{{.*\}}))?')
BRANCH = re.compile(rf'  branch (?P<cond>{N}) {N}\((?P<left>[^()]*)\) {N}\((?P<right>[^()]*)\)')
JUMP = re.compile(rf'  jump {N}\((?P<args>[^()]*)\)')
RETURN = re.compile(r'  ret\((?P<args>[^()]*)\)')
TRAP = re.compile(rf'  trap {N}')
WIDTHS = {'u8': (8, False), 'u16': (16, False), 'u32': (32, False),
          'u64': (64, False), 'usize': (64, False), 'i8': (8, True),
          'i16': (16, True), 'i32': (32, True), 'i64': (64, True), 'isize': (64, True)}


def parameters(text):
    result = {}
    if not text:
        return result
    for item in text.split(','):
        match = re.fullmatch(rf'({N}):({N})', item)
        if match is None or match[1] in result:
            raise ValueError('ambiguous typed declaration')
        result[match[1]] = match[2]
    return result


def rewrite(source):
    if not isinstance(source, str) or '\r' in source or not source.endswith('\n'):
        raise ValueError('constant pass requires canonical LF source')
    rows = source.splitlines(keepends=True)
    if not rows or re.fullmatch(rf'hia-asm\.v1 hepta\.hia\.program\.v8 {N}\n', rows[0]) is None:
        raise ValueError('constant pass requires explicit Core v8 source')
    output, audit = [rows[0]], []
    function = block = None
    terminated = False
    definitions, constants, aliases = {}, {}, {}

    def operands(text):
        names = [] if not text else text.split(',')
        if any(re.fullmatch(N, name) is None or name not in definitions for name in names):
            raise ValueError('operand is not dominated in the same block')
        return [aliases.get(name, name) for name in names]

    def replaced(row, match, groups):
        edits = [(match.start(group), match.end(group), ','.join(operands(match[group])))
                 for group in groups]
        for start, end, value in sorted(edits, reverse=True):
            row = row[:start] + value + row[end:]
        return row

    for number, raw in enumerate(rows[1:], 2):
        row = raw[:-1]
        if row == '':
            output.append(raw); continue
        if function is None:
            match = FUNCTION.fullmatch(row)
            if match is None:
                raise ValueError('unparsed text outside a function')
            parameters(match[2]); function = match[1]; block = None
            output.append(raw); continue
        if row == 'end':
            if block is None or not terminated:
                raise ValueError('unterminated block')
            function = block = None; output.append(raw); continue
        match = BLOCK.fullmatch(row)
        if match is not None:
            if block is not None and not terminated:
                raise ValueError('block has no terminator')
            block = match[1]; definitions = parameters(match[2])
            constants, aliases, terminated = {}, {}, False
            output.append(raw); continue
        if block is None or terminated:
            raise ValueError('instruction outside an active block')
        match = OP.fullmatch(row)
        if match is not None:
            operands(match['args'])
            declared = {} if match['lhs'] == '_' else parameters(match['lhs'])
            if definitions.keys() & declared.keys():
                raise ValueError('duplicate same-block SSA definition')
            metadata = {} if match['meta'] is None else json.loads(match['meta'], object_pairs_hook=strict_object)
            remove = False
            if match['opcode'] == 'const' and len(declared) == 1:
                name, typ = next(iter(declared.items()))
                if typ in WIDTHS:
                    if match['args'] or set(metadata) != {'value'} or type(metadata['value']) is not int:
                        raise ValueError('ambiguous integer constant')
                    bits, signed = WIDTHS[typ]; value = metadata['value']
                    low, high = (-(1 << (bits - 1)), (1 << (bits - 1)) - 1) if signed else (0, (1 << bits) - 1)
                    if not low <= value <= high:
                        raise ValueError('out-of-range integer constant')
                    key = (typ, value)
                    if key in constants:
                        aliases[name] = constants[key]; remove = True
                        audit.append({'function': function, 'block': block, 'line': number,
                                      'removed': name, 'retained': constants[key],
                                      'type': typ, 'value': value})
                    else:
                        constants[key] = name
            definitions.update(declared)
            if not remove:
                output.append(replaced(row, match, ['args']) + '\n')
            continue
        match = BRANCH.fullmatch(row)
        if match is not None:
            if definitions.get(match['cond']) != 'bool':
                raise ValueError('branch condition is not a local boolean')
            output.append(replaced(row, match, ['cond', 'left', 'right']) + '\n')
        elif (match := JUMP.fullmatch(row)) is not None or (match := RETURN.fullmatch(row)) is not None:
            output.append(replaced(row, match, ['args']) + '\n')
        elif TRAP.fullmatch(row) is not None:
            output.append(raw)
        else:
            raise ValueError('unparsed constant-pass instruction or terminator')
        terminated = True
    if function is not None:
        raise ValueError('unterminated function')
    return ''.join(output), audit
