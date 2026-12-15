#!/usr/bin/env python3
"""Compose raw JSON -> Value -> Context schema and semantic validation in HIA."""
from pathlib import Path
import argparse
import json
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / 'protocol'))
from generate_json_normalize import F, allocate, borrow, cleanup, end_loans, load_u32

MAX = 1 << 20
ALLOC = 0x80000d01


def render():
    f = F('pc_context_json_validate', ['readbuf'], 'u32', alloc=True)
    metadata, ok = allocate(f, f.c(16, 'usize'))
    f.br(ok, 'measure', f.p + [metadata],
         'metadata_cleanup', [metadata, f.c(ALLOC, 'u32')])

    source, metadata = f.block('measure', ['readbuf', 'buffer'])
    meta = borrow(f, metadata, True)
    status = f.call('pc_json_forest_size', [source, meta], 'u32')
    end_loans(f, meta)
    f.br(f.cmp('eq', status, f.c(0, 'u32')),
         'allocate', [source, metadata], 'metadata_cleanup', [metadata, status])

    source, metadata = f.block('allocate', ['readbuf', 'buffer'])
    meta = borrow(f, metadata)
    node_bytes, string_bytes = load_u32(f, meta, 4), load_u32(f, meta, 8)
    end_loans(f, meta)
    nodes, nodes_ok = allocate(f, node_bytes)
    strings, strings_ok = allocate(f, string_bytes)
    owners = [metadata, nodes, strings]
    f.br(f.both(nodes_ok, strings_ok), 'parse', [source] + owners,
         'all_cleanup', owners + [f.c(ALLOC, 'u32')])

    source, metadata, nodes, strings = f.block('parse', ['readbuf'] + ['buffer'] * 3)
    node_view, string_view, meta = [borrow(f, owner, True)
                                   for owner in (nodes, strings, metadata)]
    status = f.call('pc_json_forest_parse', [source, node_view, string_view, meta], 'u32')
    end_loans(f, node_view, string_view, meta)
    owners = [metadata, nodes, strings]
    f.br(f.cmp('eq', status, f.c(0, 'u32')), 'validate', owners,
         'all_cleanup', owners + [status])

    metadata, nodes, strings = f.block('validate', ['buffer'] * 3)
    node_view, string_view = borrow(f, nodes), borrow(f, strings)
    status = f.call('pc_context_value_validate',
                    [node_view, string_view, f.c(0, 'u32')], 'u32')
    end_loans(f, node_view, string_view)
    f.j('all_cleanup', metadata, nodes, strings, status)

    metadata, nodes, strings, status = f.block('all_cleanup', ['buffer'] * 3 + ['u32'])
    cleanup(f, [metadata, nodes, strings], status)
    metadata, status = f.block('metadata_cleanup', ['buffer', 'u32'])
    cleanup(f, [metadata], status)
    return 'hia-asm.v1 hepta.hia.program.v8 pipecat_context_json\n\n' + f.end()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    abi = dict(schema='pipecat.hia.abi.v1',
               dependencies=['protocol/json_forest', 'services/context_value'],
               borrowed_exports=[dict(name='pc_context_json_validate', max_extent=MAX)])
    for path, text in ((HERE / 'context_json.hia', render()),
                       (HERE / 'context_json.abi.json', json.dumps(abi, indent=2) + '\n')):
        if args.check:
            if not path.is_file() or path.read_text() != text:
                raise SystemExit('generated source differs: ' + str(path))
        else:
            path.write_text(text)


if __name__ == '__main__':
    main()
