#!/usr/bin/env python3
"""Reproduce the literal HIA source and ABI; this tool never runs in production.

The limited typed control-flow author below emits SSA assembly directly.  Only
committed HIA and its declared HIA dependencies are compiled for native calls.
"""
from __future__ import annotations
import argparse
import ast
import json
from pathlib import Path

class Compiler:
    def __init__(self, source):
        self.ast = ast.parse(source)
        self.signatures = {n.name: ([a.annotation.id for a in n.args.args], n.returns.id) for n in self.ast.body if isinstance(n, ast.FunctionDef)}

    def module(self, name):
        output = [f'hia-asm.v1 hepta.hia.program.v8 {name}']
        for n in self.ast.body:
            if isinstance(n, ast.FunctionDef):
                output += Function(self, n).compile()
        return '\n'.join(output) + '\n'

class Function:
    def __init__(self, owner, n):
        self.owner, self.n = owner, n
        self.next_v = 0
        self.blocks = []
        self.env = {}
        for a in n.args.args:
            self.env[a.arg] = self.fresh(a.annotation.id)
        self.params = list(self.env.values())
        self.cur = self.new_block(dict(self.env), fresh=False)
        self.loops = []

    def fresh(self, t):
        v = (f'v{self.next_v}', t)
        self.next_v += 1
        return v

    def new_block(self, env, fresh=True):
        e = {k:self.fresh(v[1]) for k,v in env.items()} if fresh else dict(env)
        b = {'name': f'b{len(self.blocks)}', 'env':e, 'ops':[], 'term':None}
        self.blocks.append(b)
        return b

    def use(self, b):
        self.cur, self.env = b, dict(b['env'])

    def op(self, op, args, t, attrs=None):
        out = self.fresh(t) if t else None
        left = f'{out[0]}:{out[1]}' if out else '_'
        suffix = ' '+json.dumps(attrs, separators=(',',':')) if attrs else ''
        self.cur['ops'].append(f'  {left} = {op}({",".join(a[0] for a in args)}){suffix}')
        return out

    def const(self, value, t='u64'):
        return self.op('const', [], 'bool' if isinstance(value,bool) else t, {'value':value})

    def cast(self, value, t):
        if value[1] == t:
            return value
        assert value[1] not in ('readbuf','mutbuf','bool') and t not in ('readbuf','mutbuf','bool'), (value,t)
        return self.op('int.cast',[value],t, {'mode':'wrap'})

    def expr(self, n, expect=None):
        if isinstance(n,ast.Name):
            return self.env[n.id]
        if isinstance(n,ast.Constant):
            return self.const(n.value, expect or 'u64')
        if isinstance(n,ast.UnaryOp):
            v=self.expr(n.operand, expect)
            if isinstance(n.op,ast.Not): return self.op('bool.not',[v],'bool')
            if isinstance(n.op,ast.Invert): return self.op('bit.not',[v],v[1])
            if isinstance(n.op,ast.USub): return self.op('int.sub.wrap',[self.const(0,v[1]),v],v[1])
        if isinstance(n,ast.BinOp):
            if isinstance(n.left,ast.Constant) and not isinstance(n.right,ast.Constant):
                r=self.expr(n.right,expect); l=self.expr(n.left,r[1])
            else:
                l=self.expr(n.left,expect); r=self.expr(n.right,l[1])
            r=self.cast(r,l[1])
            ops={ast.Add:'int.add.wrap',ast.Sub:'int.sub.wrap',ast.Mult:'int.mul.wrap',ast.FloorDiv:'int.div.checked',ast.Mod:'int.rem.checked',ast.LShift:'int.shl.checked',ast.RShift:'int.shr.checked',ast.BitAnd:'bit.and',ast.BitOr:'bit.or',ast.BitXor:'bit.xor'}
            return self.op(ops[type(n.op)],[l,r],l[1])
        if isinstance(n,ast.Compare):
            assert len(n.ops)==1
            l=self.expr(n.left,expect); r=self.expr(n.comparators[0],l[1]); r=self.cast(r,l[1])
            ops={ast.Eq:'compare.eq',ast.NotEq:'compare.ne',ast.Lt:'compare.lt',ast.LtE:'compare.le',ast.Gt:'compare.gt',ast.GtE:'compare.ge'}
            return self.op(ops[type(n.ops[0])],[l,r],'bool')
        if isinstance(n,ast.BoolOp):
            vals=[self.expr(x) for x in n.values]
            v=vals[0]
            for x in vals[1:]: v=self.op('bool.and' if isinstance(n.op,ast.And) else 'bool.or',[v,x],'bool')
            return v
        if isinstance(n,ast.IfExp):
            c=self.expr(n.test); a=self.expr(n.body,expect); b=self.expr(n.orelse,a[1]); b=self.cast(b,a[1])
            return self.op('select',[c,a,b],a[1])
        if isinstance(n,ast.Call):
            name=n.func.id
            if name in ('u8','u32','u64','usize','i64'):
                return self.cast(self.expr(n.args[0]),name)
            if name=='buffer_len': return self.op('buffer.len',[self.expr(n.args[0])],'usize')
            if name=='load8': return self.op('buffer.load',[self.expr(n.args[0]), self.cast(self.expr(n.args[1]),'usize')],'u8')
            if name=='store8': return self.op('buffer.store',[self.expr(n.args[0]),self.cast(self.expr(n.args[1]),'usize'),self.cast(self.expr(n.args[2]),'u8')],None)
            params,ret=self.owner.signatures[name]
            args=[self.cast(self.expr(a,t),t) for a,t in zip(n.args,params)]
            assert len(args)==len(params)
            return self.op('call',args,ret,{'function':name})
        raise ValueError(ast.dump(n))

    def target(self,b,env):
        return b['name']+'('+','.join(env[k][0] for k in b['env'])+')'

    def jump(self,b):
        self.cur['term']='  jump '+self.target(b,self.env)

    def statements(self,stmts):
        for n in stmts:
            if self.cur['term'] is not None: break
            if isinstance(n,ast.Assign):
                assert len(n.targets)==1 and isinstance(n.targets[0],ast.Name)
                key=n.targets[0].id
                self.env[key]=self.expr(n.value,self.env.get(key,(None,None))[1])
            elif isinstance(n,ast.AnnAssign):
                self.env[n.target.id]=self.cast(self.expr(n.value,n.annotation.id),n.annotation.id)
            elif isinstance(n,ast.Expr):
                if isinstance(n.value,ast.Constant): continue
                self.expr(n.value)
            elif isinstance(n,ast.Return):
                v=self.cast(self.expr(n.value,self.n.returns.id),self.n.returns.id)
                self.cur['term']='  ret('+v[0]+')'
            elif isinstance(n,ast.If):
                c=self.expr(n.test)
                env=dict(self.env)
                a=self.new_block(env); b=self.new_block(env)
                self.cur['term']='  branch '+c[0]+' '+self.target(a,env)+' '+self.target(b,env)
                self.use(a); self.statements(n.body); aend=self.cur; ae=dict(self.env)
                self.use(b); self.statements(n.orelse); bend=self.cur; be=dict(self.env)
                ends=[(blk,e) for blk,e in [(aend,ae),(bend,be)] if blk['term'] is None]
                if not ends: self.cur=bend; self.env=be; continue
                if len(ends)==1:
                    self.cur,self.env=ends[0]; continue
                shared={k:v for k,v in ae.items() if k in be}
                join=self.new_block(shared)
                for blk,e in ends: blk['term']='  jump '+self.target(join,e)
                self.use(join)
            elif isinstance(n,ast.While):
                assert not n.orelse
                env=dict(self.env)
                cond=self.new_block(env); after=self.new_block(env)
                self.jump(cond); self.use(cond)
                c=self.expr(n.test); body=self.new_block(self.env)
                self.cur['term']='  branch '+c[0]+' '+self.target(body,self.env)+' '+self.target(after,self.env)
                self.loops.append((cond,after)); self.use(body); self.statements(n.body)
                if self.cur['term'] is None: self.jump(cond)
                self.loops.pop(); self.use(after)
            elif isinstance(n,ast.Break): self.jump(self.loops[-1][1])
            elif isinstance(n,ast.Continue): self.jump(self.loops[-1][0])
            elif isinstance(n,ast.Pass): pass
            else: raise ValueError(ast.dump(n))

    def compile(self):
        self.statements(self.n.body)
        result=[f'fn {self.n.name}('+','.join(f'{v}:{t}' for v,t in self.params)+f') -> ({self.n.returns.id}) effects(read,write,trap) entry(b0)']
        for b in self.blocks:
            assert b['term'] is not None,(self.n.name,b['name'])
            result.append('block '+b['name']+'('+','.join(f'{v}:{t}' for v,t in b['env'].values())+')')
            result.extend(b['ops']); result.append(b['term'])
        result.append('end')
        return result

ALGORITHM = r'''
def _pc_literal_u32(src: readbuf, at: usize) -> u32:
    value: u32 = u32(load8(src, at))
    value = value | (u32(load8(src, at + 1)) << 8)
    value = value | (u32(load8(src, at + 2)) << 16)
    value = value | (u32(load8(src, at + 3)) << 24)
    return value

def _pc_literal_store32(out: mutbuf, at: usize, value: u32) -> u32:
    store8(out, at, u8(value))
    store8(out, at + 1, u8(value >> 8))
    store8(out, at + 2, u8(value >> 16))
    store8(out, at + 3, u8(value >> 24))
    return 0

def _pc_literal_store_result(out: mutbuf, tag: u32, index: u64) -> u32:
    _pc_literal_store32(out, 0, tag)
    _pc_literal_store32(out, 4, 0)
    _pc_literal_store32(out, 8, u32(index))
    _pc_literal_store32(out, 12, u32(index >> 32))
    return 0

def _pc_literal_range(pool: readbuf, at: usize, size: usize, limit: usize) -> u32:
    if at > buffer_len(pool):
        return 0x80000003
    if size > buffer_len(pool) - at:
        return 0x80000003
    if size > limit:
        return 0x80000004
    return pc_utf8_validate_range(pool, at, at + size)

def _pc_literal_validate(pool: readbuf, records: readbuf, stride: usize) -> u32:
    extent: usize = buffer_len(records)
    if extent % stride != 0:
        return 0x80000002
    if extent // stride > 128:
        return 0x80000004
    limit: usize = 256
    if stride == 12:
        limit = 1048576
    at: usize = 0
    while at < extent:
        offset: usize = usize(_pc_literal_u32(records, at))
        length: usize = usize(_pc_literal_u32(records, at + 4))
        status: u32 = _pc_literal_range(pool, offset, length, limit)
        if status != 0:
            return status
        if stride == 16:
            offset = usize(_pc_literal_u32(records, at + 8))
            length = usize(_pc_literal_u32(records, at + 12))
            status = _pc_literal_range(pool, offset, length, limit)
            if status != 0:
                return status
        if stride == 12:
            flag: u32 = _pc_literal_u32(records, at + 8)
            if flag > 1:
                return 0x80000002
        at = at + stride
    return 0

def _pc_literal_equal(a: readbuf, start: usize, b: readbuf, other: usize, count: usize) -> bool:
    i: usize = 0
    while i < count:
        if load8(a, start + i) != load8(b, other + i):
            return False
        i = i + 1
    return True

def pc_text_longest_partial(src: readbuf, pool: readbuf, candidates: readbuf) -> u32:
    status: u32 = pc_utf8_validate(src)
    if status != 0:
        return status
    status = _pc_literal_validate(pool, candidates, 8)
    if status != 0:
        return status
    longest: usize = 0
    at: usize = 0
    n: usize = buffer_len(src)
    while at < buffer_len(candidates):
        start: usize = usize(_pc_literal_u32(candidates, at))
        size: usize = usize(_pc_literal_u32(candidates, at + 4))
        stop: usize = start + size
        cursor: usize = start
        count: usize = 0
        while cursor < stop:
            packed: u64 = _pc_literal_scalar(pool, cursor)
            cursor = usize(packed >> 32)
            count = count + 1
            prefix: usize = cursor - start
            if cursor < stop and count > longest and prefix <= n:
                if _pc_literal_equal(src, n - prefix, pool, start, prefix):
                    longest = count
        at = at + 8
    return u32(longest)

def _pc_literal_matches(src: readbuf, scan: usize, scan_chars: usize, pool: readbuf, start: usize, size: usize, work: mutbuf) -> usize:
    if size == 0:
        return scan_chars + 1
    _pc_literal_store32(work, 0, 0)
    i: usize = 1
    matched: usize = 0
    while i < size:
        if load8(pool, start + i) == load8(pool, start + matched):
            matched = matched + 1
            _pc_literal_store32(work, i * 4, u32(matched))
            i = i + 1
        else:
            if matched != 0:
                matched = usize(_pc_literal_work_get(work, (matched - 1) * 4))
            else:
                _pc_literal_store32(work, i * 4, 0)
                i = i + 1
    i = scan
    matched = 0
    count: usize = 0
    while i < buffer_len(src):
        if load8(src, i) == load8(pool, start + matched):
            i = i + 1
            matched = matched + 1
            if matched == size:
                count = count + 1
                matched = 0
        else:
            if matched != 0:
                matched = usize(_pc_literal_work_get(work, (matched - 1) * 4))
            else:
                i = i + 1
    return count

def pc_text_parse_tags(src: readbuf, pool: readbuf, tags: readbuf, current_tag: u32, current_index: u64, work: mutbuf, out: mutbuf) -> u32:
    status: u32 = pc_utf8_validate(src)
    if status != 0:
        return status
    status = _pc_literal_validate(pool, tags, 16)
    if status != 0:
        return status
    count: usize = buffer_len(tags) // 16
    if current_tag != 0xffffffff:
        if usize(current_tag) >= count:
            return 0x80000006
    if buffer_len(work) < 1024 or buffer_len(out) < 16:
        return 0x80000005
    chars: usize = usize(pc_text_scalar_count(src))
    scan: usize = usize(pc_text_char_to_byte(src, usize(current_index)))
    scan_chars: usize = 0
    if current_index < u64(chars):
        scan_chars = chars - usize(current_index)
    if current_tag != 0xffffffff:
        at: usize = usize(current_tag) * 16
        offset: usize = usize(_pc_literal_u32(tags, at + 8))
        length: usize = usize(_pc_literal_u32(tags, at + 12))
        ends: usize = _pc_literal_matches(src, scan, scan_chars, pool, offset, length, work)
        if ends != 0:
            return _pc_literal_store_result(out, 0xffffffff, u64(chars))
        return _pc_literal_store_result(out, current_tag, current_index)
    at: usize = 0
    while at < buffer_len(tags):
        offset: usize = usize(_pc_literal_u32(tags, at))
        length: usize = usize(_pc_literal_u32(tags, at + 4))
        starts: usize = _pc_literal_matches(src, scan, scan_chars, pool, offset, length, work)
        offset = usize(_pc_literal_u32(tags, at + 8))
        length = usize(_pc_literal_u32(tags, at + 12))
        ends: usize = _pc_literal_matches(src, scan, scan_chars, pool, offset, length, work)
        if starts == 0 and ends == 0:
            return _pc_literal_store_result(out, 0xffffffff, current_index)
        if starts > ends:
            return _pc_literal_store_result(out, u32(at // 16), u64(chars))
        if starts == ends:
            return _pc_literal_store_result(out, 0xffffffff, u64(chars))
        at = at + 16
    return _pc_literal_store_result(out, 0xffffffff, current_index)

def _pc_literal_whitespace(cp: u32) -> bool:
    return (cp >= 9 and cp <= 13) or cp == 32 or cp == 133 or cp == 160 or cp == 5760 or (cp >= 8192 and cp <= 8202) or cp == 8232 or cp == 8233 or cp == 8239 or cp == 8287 or cp == 12288

def _pc_literal_last_whitespace(pool: readbuf, start: usize, stop: usize) -> bool:
    at: usize = stop - 1
    while at > start:
        value: u8 = load8(pool, at)
        if value < 128 or value >= 192:
            break
        at = at - 1
    return _pc_literal_whitespace(u32(_pc_literal_scalar(pool, at)))

def pc_text_concat_parts(pool: readbuf, parts: readbuf, out: mutbuf) -> u32:
    status: u32 = _pc_literal_validate(pool, parts, 12)
    if status != 0:
        return status
    at: usize = 0
    raw_size: usize = 0
    first: usize = 1048577
    last: usize = 0
    last_flag: u32 = 0
    last_ws: bool = False
    while at < buffer_len(parts):
        start: usize = usize(_pc_literal_u32(parts, at))
        size: usize = usize(_pc_literal_u32(parts, at + 4))
        flag: u32 = _pc_literal_u32(parts, at + 8)
        if size != 0:
            first_ws: bool = _pc_literal_whitespace(u32(_pc_literal_scalar(pool, start)))
            add_space: bool = False
            if raw_size != 0:
                if last_flag == flag:
                    add_space = flag == 0
                else:
                    add_space = not last_ws and not first_ws
            if add_space:
                if raw_size == 1048576:
                    return 0x80000004
                raw_size = raw_size + 1
            if size > 1048576 - raw_size:
                return 0x80000004
            cursor: usize = start
            stop: usize = start + size
            while cursor < stop:
                packed: u64 = _pc_literal_scalar(pool, cursor)
                next_at: usize = usize(packed >> 32)
                last_ws = _pc_literal_whitespace(u32(packed))
                if not last_ws:
                    if first == 1048577:
                        first = raw_size + cursor - start
                    last = raw_size + next_at - start
                cursor = next_at
            raw_size = raw_size + size
            last_flag = flag
        at = at + 12
    needed: usize = 0
    if first != 1048577:
        needed = last - first
    if needed > buffer_len(out):
        return 0x80000005
    if needed == 0:
        return 0
    at = 0
    raw_size = 0
    last_flag = 0
    last_ws = False
    while at < buffer_len(parts):
        start: usize = usize(_pc_literal_u32(parts, at))
        size: usize = usize(_pc_literal_u32(parts, at + 4))
        flag: u32 = _pc_literal_u32(parts, at + 8)
        if size != 0:
            first_ws: bool = _pc_literal_whitespace(u32(_pc_literal_scalar(pool, start)))
            add_space: bool = False
            if raw_size != 0:
                if last_flag == flag:
                    add_space = flag == 0
                else:
                    add_space = not last_ws and not first_ws
            if add_space:
                if raw_size >= first and raw_size < last:
                    store8(out, raw_size - first, 32)
                raw_size = raw_size + 1
            begin: usize = raw_size
            end: usize = raw_size + size
            if begin < first:
                begin = first
            if end > last:
                end = last
            if begin < end:
                _pc_literal_copy(pool, out, start + begin - raw_size, begin - first, end - begin)
            last_ws = _pc_literal_last_whitespace(pool, start, start + size)
            raw_size = raw_size + size
            last_flag = flag
        at = at + 12
    return u32(needed)

def pc_text_is_sentence_ending(cp: u32) -> u32:
    if cp > 1114111 or (cp >= 55296 and cp <= 57343):
        return 0x80000007
    if cp == 46 or cp == 33 or cp == 63 or cp == 59 or cp == 8230 or cp == 12290 or cp == 65311 or cp == 65281 or cp == 65307 or cp == 65294 or cp == 65377 or cp == 2404 or cp == 2405 or cp == 1567 or cp == 1563 or cp == 1748 or cp == 1551 or cp == 4170 or cp == 4171 or cp == 6100 or cp == 6101 or cp == 3788 or cp == 3853 or cp == 3854 or cp == 1417 or cp == 1372 or cp == 1374 or cp == 4962 or cp == 4967 or cp == 4968:
        return 1
    return 0
'''

HELPERS = r'''
fn _pc_literal_scalar(src:readbuf,at:usize) -> (u64) effects(read,write,trap) entry(entry)
block entry(src:readbuf,at:usize)
  cp:u32,next:usize = call(src,at) {"function":"_pc_text_next"}
  cp64:u64 = int.cast(cp) {"mode":"wrap"}
  next64:u64 = int.cast(next) {"mode":"wrap"}
  shift:u64 = const() {"value":32}
  upper:u64 = int.shl.checked(next64,shift)
  packed:u64 = bit.or(upper,cp64)
  ret(packed)
end
fn _pc_literal_work_get(work:mutbuf,at:usize) -> (u32) effects(read,write,trap) entry(entry)
block entry(work:mutbuf,at:usize)
  source:readbuf = borrow.read(work)
  value:u32 = call(source,at) {"function":"_pc_literal_u32"}
  _ = loan.end(source)
  ret(value)
end
fn _pc_literal_copy(src:readbuf,out:mutbuf,source:usize,destination:usize,count:usize) -> (u32) effects(read,write,trap) entry(entry)
block entry(src:readbuf,out:mutbuf,source:usize,destination:usize,count:usize)
  _ = buffer.copy_range(out,src,destination,source,count)
  zero:u32 = const() {"value":0}
  ret(zero)
end
'''

ABI = {
    "schema": "pipecat.hia.abi.v1",
    "dependencies": ["text/markup"],
    "borrowed_exports": [{"name": name, "max_extent": 1048576} for name in (
        "pc_text_longest_partial", "pc_text_parse_tags", "pc_text_concat_parts")],
}
def render():
    compiler = Compiler(ALGORITHM)
    compiler.signatures.update({
        "pc_utf8_validate": (["readbuf"], "u32"),
        "pc_utf8_validate_range": (["readbuf", "usize", "usize"], "u32"),
        "pc_text_scalar_count": (["readbuf"], "u32"),
        "pc_text_char_to_byte": (["readbuf", "usize"], "u32"),
        "_pc_literal_scalar": (["readbuf", "usize"], "u64"),
        "_pc_literal_work_get": (["mutbuf", "usize"], "u32"),
        "_pc_literal_copy": (["readbuf", "mutbuf", "usize", "usize", "usize"], "u32"),
    })
    source = compiler.module("pipecat_text_literal") + HELPERS
    return {"literal.hia": source, "literal.abi.json": json.dumps(ABI, indent=2) + "\n"}

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    for name, content in render().items():
        path = root / name
        if args.check:
            if not path.is_file() or path.read_text() != content:
                raise SystemExit("generated file differs: " + str(path))
        else:
            path.write_text(content)
        print(name, len(content.encode()), "verified" if args.check else "written")
if __name__ == "__main__":
    main()
