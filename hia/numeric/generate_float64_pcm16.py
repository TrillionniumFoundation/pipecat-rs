#!/usr/bin/env python3
"""Reproduce the exact integer HIA binary64-by-PCM16 multiplier.

This limited typed SSA author is a development tool only. Production compiles
float64_pcm16.hia and the frozen numeric/float64_ops dependency directly.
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
def pc_f64_mul_i16(weight_bits: u64, sample: i16) -> u64:
    exponent: u64 = (weight_bits >> 52) & 2047
    sign: u64 = weight_bits & 0x8000000000000000
    if sample == 0:
        if exponent >= 1 and exponent <= 2046:
            return sign
        return pc_f64_mul(weight_bits, pc_f64_from_i64(i64(sample)))
    if exponent == 0 or exponent > 2030:
        return pc_f64_mul(weight_bits, pc_f64_from_i64(i64(sample)))
    wide: i64 = i64(sample)
    magnitude: u64 = u64(wide)
    if wide < 0:
        magnitude = u64(-wide)
        sign = sign ^ 0x8000000000000000
    top: u64 = magnitude
    k: u64 = 0
    if top >= 256:
        top = top >> 8
        k = k + 8
    if top >= 16:
        top = top >> 4
        k = k + 4
    if top >= 4:
        top = top >> 2
        k = k + 2
    if top >= 2:
        k = k + 1
    scale: u64 = 15 - k
    normalized: u64 = magnitude << scale
    mantissa: u64 = (weight_bits & 0x000fffffffffffff) | 0x0010000000000000
    a: u64 = (mantissa & 0xffffffff) * normalized
    b: u64 = (mantissa >> 32) * normalized
    low: u64 = a + (b << 32)
    high: u64 = b >> 32
    if low < a:
        high = high + 1
    shift: u64 = 15
    if high >= 16:
        shift = 16
    rounded: u64 = (low >> shift) | (high << (64 - shift))
    remainder: u64 = low & ((u64(1) << shift) - 1)
    half: u64 = u64(1) << (shift - 1)
    if remainder > half or (remainder == half and (rounded & 1) != 0):
        rounded = rounded + 1
    exponent = exponent + shift - scale
    if rounded == 0x0020000000000000:
        rounded = rounded >> 1
        exponent = exponent + 1
    return sign | (exponent << 52) | (rounded & 0x000fffffffffffff)
'''

ABI = {"schema": "pipecat.hia.abi.v1", "dependencies": ["numeric/float64_ops"],
       "borrowed_exports": []}

def render():
    compiler = Compiler(ALGORITHM)
    compiler.signatures.update({
        "pc_f64_from_i64": (["i64"], "u64"),
        "pc_f64_mul": (["u64", "u64"], "u64"),
    })
    return {
        "float64_pcm16.hia": compiler.module("pipecat_float64_pcm16"),
        "float64_pcm16.abi.json": json.dumps(ABI, indent=2) + "\n",
    }

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    for name, text in render().items():
        path = root / name
        if args.check:
            if not path.is_file() or path.read_text() != text:
                raise SystemExit("generated file differs: " + str(path))
        else:
            path.write_text(text)
        print(name, len(text.encode()), "verified" if args.check else "written")
if __name__ == "__main__":
    main()
