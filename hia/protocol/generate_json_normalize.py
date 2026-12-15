#!/usr/bin/env python3
"""Compose raw JSON admission/materialization with native Value serialization."""
from pathlib import Path
import argparse
import json

from generate_json_number_format import F, clear

HERE = Path(__file__).resolve().parent
MAX = 1 << 20
ALLOC = 0x80000b02


def borrow(f, owner, mutable=False):
    return f.op('borrow.mut' if mutable else 'borrow.read', [owner],
                'mutbuf' if mutable else 'readbuf')


def end_loans(f, *loans):
    for loan in loans:
        f.op('loan.end', [loan])


def allocate(f, size):
    owner, ok = f.var(), f.var()
    f.lines.append('  ' + owner + ':buffer,' + ok +
                   ':bool = buffer.try_new(' + size + ')')
    return owner, ok


def load_u32(f, data, offset):
    value = f.c(0)
    for i in range(4):
        byte = f.op('buffer.load', [data, f.c(offset + i, 'usize')], 'u8')
        value = f.bor(value, f.shl(f.cast(byte, 'u64'), f.c(8 * i)))
    return f.cast(value, 'usize')


def cleanup(f, owners, result):
    for owner in owners:
        clear(f, owner)
    f.ret(result)


def render():
    parts = ['hia-asm.v1 hepta.hia.program.v8 pipecat_json_normalize\n']
    for writing in (False, True):
        types = ['readbuf'] + (['mutbuf'] if writing else [])
        name = 'pc_json_normalize_write' if writing else 'pc_json_normalize_size'
        f = F(name, types, 'u32', alloc=True)
        metadata, ok = allocate(f, f.c(16, 'usize'))
        f.br(ok, 'measure_forest', f.p + [metadata],
             'metadata_cleanup', [metadata, f.c(ALLOC, 'u32')])

        args = f.block('measure_forest', types + ['buffer'])
        metadata = args[-1]
        meta = borrow(f, metadata, True)
        status = f.call('pc_json_forest_size', [args[0], meta], 'u32')
        end_loans(f, meta)
        f.br(f.cmp('eq', status, f.c(0, 'u32')),
             'allocate_forest', args, 'metadata_cleanup', [metadata, status])

        args = f.block('allocate_forest', types + ['buffer'])
        metadata = args[-1]
        meta = borrow(f, metadata)
        # The successful dependency call publishes precisely four little-endian
        # u32 fields. Its profile has already bounded both extents to 1 MiB.
        node_bytes, string_bytes = load_u32(f, meta, 4), load_u32(f, meta, 8)
        end_loans(f, meta)
        nodes, nodes_ok = allocate(f, node_bytes)
        strings, strings_ok = allocate(f, string_bytes)
        owners = [metadata, nodes, strings]
        f.br(f.both(nodes_ok, strings_ok), 'parse', args + [nodes, strings],
             'forest_cleanup', owners + [f.c(ALLOC, 'u32')])

        args = f.block('parse', types + ['buffer'] * 3)
        metadata, nodes, strings = args[-3:]
        node_view, string_view, meta = [borrow(f, owner, True)
                                       for owner in (nodes, strings, metadata)]
        status = f.call('pc_json_forest_parse',
                        [args[0], node_view, string_view, meta], 'u32')
        end_loans(f, node_view, string_view, meta)
        f.br(f.cmp('eq', status, f.c(0, 'u32')), 'serialize', args,
             'forest_cleanup', args[-3:] + [status])

        args = f.block('serialize', types + ['buffer'] * 3)
        metadata, nodes, strings = args[-3:]
        node_view, string_view = borrow(f, nodes), borrow(f, strings)
        serial_args = [node_view, string_view, f.c(0, 'u32')]
        if writing:
            serial_args.append(args[1])
        # The serializer completes its allocating size pass and capacity check
        # before its first output store. No additional fallible work follows.
        status = f.call('pc_value_json_write' if writing else 'pc_value_json_size',
                        serial_args, 'u32')
        end_loans(f, node_view, string_view)
        f.j('forest_cleanup', *args[-3:], status)

        owners_and_status = f.block('forest_cleanup', ['buffer'] * 3 + ['u32'])
        cleanup(f, owners_and_status[:-1], owners_and_status[-1])
        metadata, status = f.block('metadata_cleanup', ['buffer', 'u32'])
        cleanup(f, [metadata], status)
        parts.append(f.end())
    return '\n'.join(parts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    abi = {
        'schema': 'pipecat.hia.abi.v1',
        'dependencies': ['protocol/json_forest', 'protocol/value_json'],
        'borrowed_exports': [
            {'name': name, 'max_extent': MAX}
            for name in ('pc_json_normalize_size', 'pc_json_normalize_write')
        ],
    }
    for path, data in (
        (HERE / 'json_normalize.hia', render()),
        (HERE / 'json_normalize.abi.json', json.dumps(abi, indent=2) + '\n'),
    ):
        if args.check:
            if not path.is_file() or path.read_text() != data:
                raise SystemExit('generated source differs: ' + str(path))
        else:
            path.write_text(data)


if __name__ == '__main__':
    main()
