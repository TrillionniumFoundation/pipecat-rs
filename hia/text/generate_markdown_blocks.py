#!/usr/bin/env python3
"""Emit public Markdown block filtering and interruption; not full CommonMark."""
from pathlib import Path
import argparse,json
from generate_literal import Compiler

ALGORITHM=r'''
def _mb_get32(src: readbuf, at: usize) -> u32:
    value: u32 = u32(load8(src, at))
    value = value | (u32(load8(src, at + 1)) << 8)
    value = value | (u32(load8(src, at + 2)) << 16)
    return value | (u32(load8(src, at + 3)) << 24)

def _mb_put32(out: mutbuf, at: usize, value: u32) -> u32:
    store8(out, at, u8(value))
    store8(out, at + 1, u8(value >> 8))
    store8(out, at + 2, u8(value >> 16))
    store8(out, at + 3, u8(value >> 24))
    return 0

def _mb_flags(state: readbuf) -> u32:
    if buffer_len(state) < 32:
        return 0x80001a02
    if _mb_get32(state, 0) != 0x314b424d or _mb_get32(state, 4) != 1:
        return 0x80001a02
    flags: u32 = _mb_get32(state, 8)
    if flags > 4:
        return 0x80001a02
    at: usize = 12
    while at < 32:
        if load8(state, at) != 0:
            return 0x80001a02
        at = at + 1
    return flags

def pc_markdown_blocks_init(state: mutbuf) -> u32:
    if buffer_len(state) < 32:
        return 0x80001a03
    at: usize = 0
    while at < 32:
        store8(state, at, 0)
        at = at + 1
    _mb_put32(state, 0, 0x314b424d)
    _mb_put32(state, 4, 1)
    return 0

def pc_markdown_blocks_snapshot(state: readbuf, out: mutbuf) -> u32:
    flags: u32 = _mb_flags(state)
    if flags > 4:
        return flags
    if buffer_len(out) < 32:
        return 0x80001a03
    _pc_literal_copy(state, out, 0, 0, 32)
    return 0

def _mb_lower(value: u8) -> u8:
    if value >= 65 and value <= 90:
        return value + 32
    return value

def _mb_tag(work: mutbuf, at: usize, end: usize, closing: u32) -> bool:
    size: usize = 7 + usize(closing)
    if at > end:
        return False
    if end - at < size:
        return False
    if load8(work, at) != 60:
        return False
    at = at + 1
    if closing == 1:
        if load8(work, at) != 47:
            return False
        at = at + 1
    if _mb_lower(load8(work, at)) != 116:
        return False
    if _mb_lower(load8(work, at + 1)) != 97:
        return False
    if _mb_lower(load8(work, at + 2)) != 98:
        return False
    if _mb_lower(load8(work, at + 3)) != 108:
        return False
    if _mb_lower(load8(work, at + 4)) != 101:
        return False
    return load8(work, at + 5) == 62

def _mb_find_tag(work: mutbuf, at: usize, end: usize, closing: u32) -> usize:
    while at < end:
        if _mb_tag(work, at, end, closing):
            return at
        at = at + 1
    return end

def _mb_find_ticks(work: mutbuf, at: usize, end: usize) -> usize:
    while at < end:
        if end - at >= 3:
            if load8(work, at) == 96 and load8(work, at + 1) == 96 and load8(work, at + 2) == 96:
                return at
        at = at + 1
    return end

def _mb_move_left(work: mutbuf, start: usize, out: usize, size: usize) -> u32:
    at: usize = 0
    while at < size:
        store8(work, out + at, load8(work, start + at))
        at = at + 1
    return 0

def _mb_trim_start(work: mutbuf, at: usize, end: usize) -> usize:
    packed: u64 = 0
    while at < end:
        packed = _mb_scalar(work, at)
        if not _pc_literal_whitespace(u32(packed)):
            break
        at = usize(packed >> 32)
    return at

def _mb_trim(work: mutbuf, end: usize) -> usize:
    start: usize = _mb_trim_start(work, 0, end)
    at: usize = start
    stop: usize = start
    packed: u64 = 0
    while at < end:
        packed = _mb_scalar(work, at)
        at = usize(packed >> 32)
        if not _pc_literal_whitespace(u32(packed)):
            stop = at
    _mb_move_left(work, start, 0, stop - start)
    return stop - start

def _mb_strip_tables(work: mutbuf, end: usize) -> usize:
    scan: usize = 0
    used: usize = 0
    first: usize = 0
    last: usize = 0
    while scan < end:
        first = _mb_find_tag(work, scan, end, 0)
        if first == end:
            break
        last = _mb_find_tag(work, first + 7, end, 1)
        if last == end:
            break
        _mb_move_left(work, scan, used, first - scan)
        used = used + first - scan
        scan = last + 8
    _mb_move_left(work, scan, used, end - scan)
    return used + end - scan
'''

ALGORITHM+=r'''
def _mb_code(work: mutbuf, end: usize, flags: u32) -> u64:
    first: usize = _mb_find_ticks(work, 0, end)
    size: usize = end
    last: usize = 0
    cursor: usize = 0
    next: usize = 0
    if flags & 1 != 0:
        if first == end:
            return u64(flags) << 32
        flags = flags & 0xfffffffe
        _mb_move_left(work, first + 3, 0, end - first - 3)
        size = _mb_trim(work, end - first - 3)
        return (u64(flags) << 32) | u64(size)
    if first == end:
        return (u64(flags) << 32) | u64(end)
    if _mb_trim_start(work, 0, first) == first:
        return u64(flags | 1) << 32
    last = first
    cursor = first + 3
    while cursor < end:
        next = _mb_find_ticks(work, cursor, end)
        if next == end:
            break
        last = next
        cursor = next + 3
    if last != first:
        store8(work, first, 32)
        _mb_move_left(work, last + 3, first + 1, end - last - 3)
        size = _mb_trim(work, first + 1 + end - last - 3)
    else:
        flags = flags | 1
        size = _mb_trim(work, first)
    return (u64(flags) << 32) | u64(size)

def _mb_tables(work: mutbuf, end: usize, flags: u32) -> u64:
    end = _mb_strip_tables(work, end)
    first: usize = 0
    last: usize = end
    cursor: usize = 0
    next: usize = 0
    size: usize = 0
    if flags & 2 != 0:
        while cursor < end:
            next = _mb_find_tag(work, cursor, end, 1)
            if next == end:
                break
            last = next
            cursor = next + 8
        if last == end:
            return u64(flags) << 32
        flags = flags & 0xfffffffd
        _mb_move_left(work, last + 8, 0, end - last - 8)
        size = _mb_trim(work, end - last - 8)
        return (u64(flags) << 32) | u64(size)
    first = _mb_find_tag(work, 0, end, 0)
    if first != end:
        flags = flags | 2
        end = first
    size = _mb_trim(work, end)
    return (u64(flags) << 32) | u64(size)

def _mb_prepare(flags: u32, op: u32, src: readbuf, work: mutbuf) -> u64:
    end: usize = buffer_len(src)
    _pc_literal_copy(src, work, 0, 0, end)
    if op == 2:
        return u64(4) << 32
    if op == 3:
        return u64(flags & 3) << 32
    if flags == 4:
        return (u64(flags) << 32) | u64(end)
    if op == 0:
        return _mb_code(work, end, flags)
    return _mb_tables(work, end, flags)

def _mb_input(op: u32, src: readbuf, work: mutbuf, meta: mutbuf) -> u32:
    if op > 3:
        return 0x80001a01
    if op >= 2 and buffer_len(src) != 0:
        return 0x80001a01
    if pc_utf8_validate(src) != 0:
        return 0x80001a01
    if buffer_len(work) < buffer_len(src) or buffer_len(meta) < 16:
        return 0x80001a03
    return 0

def _mb_metadata(meta: mutbuf, packed: u64) -> u32:
    _mb_put32(meta, 0, u32(packed))
    _mb_put32(meta, 4, 0)
    _mb_put32(meta, 8, u32(packed >> 32))
    _mb_put32(meta, 12, 1)
    return 0

def pc_markdown_blocks_size(state: readbuf, op: u32, src: readbuf, work: mutbuf, meta: mutbuf) -> u32:
    flags: u32 = _mb_flags(state)
    if flags > 4:
        return flags
    status: u32 = _mb_input(op, src, work, meta)
    if status != 0:
        return status
    packed: u64 = _mb_prepare(flags, op, src, work)
    _mb_metadata(meta, packed)
    return 0

def pc_markdown_blocks_write(state: mutbuf, op: u32, src: readbuf, work: mutbuf, out: mutbuf, meta: mutbuf) -> u32:
    flags: u32 = _mb_state_flags(state)
    if flags > 4:
        return flags
    status: u32 = _mb_input(op, src, work, meta)
    if status != 0:
        return status
    packed: u64 = _mb_prepare(flags, op, src, work)
    size: usize = usize(u32(packed))
    if buffer_len(out) < size:
        return 0x80001a03
    _mb_output(work, out, size)
    _mb_put32(state, 8, u32(packed >> 32))
    _mb_metadata(meta, packed)
    return 0
'''

HELPERS=r'''
fn _mb_scalar(work:mutbuf,at:usize) -> (u64) effects(read,write,trap) entry(entry)
block entry(work:mutbuf,at:usize)
  source:readbuf = borrow.read(work)
  value:u64 = call(source,at) {"function":"_pc_literal_scalar"}
  _ = loan.end(source)
  ret(value)
end
fn _mb_state_flags(state:mutbuf) -> (u32) effects(read,write,trap) entry(entry)
block entry(state:mutbuf)
  source:readbuf = borrow.read(state)
  value:u32 = call(source) {"function":"_mb_flags"}
  _ = loan.end(source)
  ret(value)
end
fn _mb_output(work:mutbuf,out:mutbuf,size:usize) -> (u32) effects(read,write,trap) entry(entry)
block entry(work:mutbuf,out:mutbuf,size:usize)
  source:readbuf = borrow.read(work)
  _ = buffer.copy(out,source,size)
  _ = loan.end(source)
  zero:u32 = const() {"value":0}
  ret(zero)
end
'''

ABI=dict(schema='pipecat.hia.abi.v1',dependencies=['text/literal'],
    borrowed_exports=[dict(name='pc_markdown_blocks_'+name,max_extent=1048576)
                      for name in ['init','snapshot','size','write']])

def render():
    author=Compiler(ALGORITHM)
    author.signatures.update({
        'pc_utf8_validate':(['readbuf'],'u32'),
        '_pc_literal_copy':(['readbuf','mutbuf','usize','usize','usize'],'u32'),
        '_pc_literal_whitespace':(['u32'],'bool'),
        '_mb_scalar':(['mutbuf','usize'],'u64'),
        '_mb_state_flags':(['mutbuf'],'u32'),
        '_mb_output':(['mutbuf','mutbuf','usize'],'u32'),
    })
    return {'markdown_blocks.hia':author.module('pipecat_markdown_blocks')+HELPERS,
            'markdown_blocks.abi.json':json.dumps(ABI,indent=2)+'\n'}

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--check',action='store_true');args=parser.parse_args()
    root=Path(__file__).resolve().parent
    for name,content in render().items():
        path=root/name
        if args.check:
            if not path.is_file() or path.read_text()!=content:raise SystemExit('generated file differs: '+str(path))
        else:path.write_text(content)
        print(name,len(content.encode()),'verified' if args.check else 'written')

if __name__=='__main__':main()
