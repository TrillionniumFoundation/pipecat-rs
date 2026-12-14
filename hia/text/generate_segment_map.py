#!/usr/bin/env python3
"""Deterministically author TextSegmentMap HIA with the locked Hepta SSA aid.

The typed authoring input is not a runtime implementation. The emitted Core is
independently admitted and compiled by the ordinary locked compiler.
"""
from __future__ import annotations
import argparse,ast,hashlib,importlib.util,json,os,sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
AUTHOR_SHA256="3c31aebb1114987142c14742cd10ee3efb6967fb25b74c7d1fdb5620947466a0"
CONSTANTS=dict(INPUT_MAGIC=0x31504d53,STATE_MAGIC=0x31534d54,
 E_UTF8=0x80000001,E_SMALL=0x80000002,E_PROFILE=0x80000003,E_ARGUMENT=0x80000004,
 E_LIMITS=0x80000010,E_TEXT=0x80000011,E_TOKENS=0x80000012,E_SEGMENTS=0x80000013,
 E_WORD=0x80000014,E_DIFF=0x80000015,E_SEGMENT_SHAPE=0x80000016,E_UNALIGNED=0x80000017,E_STATE=0x80000018,
 TOKA=256,TOKB=65792,DP=131328,STAMP=164096,STACK=196864,BLOCKS=327936,
 SEGS=426240,SORTA=557312,SORTB=590080,WORK_BYTES=622848)
FOREIGN={"decode":(["readbuf","u64"],"u64"),"klass":(["u64"],"u64"),
 "fold":(["u64","u64"],"u64"),"valid_utf8":(["readbuf","u64","u64"],"u64")}
PUBLIC=["pc_text_segment_map_create","pc_text_segment_map_advance","pc_text_segment_map_belongs",
 "pc_text_segment_map_snapshot","pc_text_segment_map_reset","pc_text_segment_map_clear",
 "pc_text_segment_map_default_packet"]
def locked_toolchain(path):
    path=Path(path).resolve(strict=True)
    lock=json.loads((ROOT/"hia/toolchain.lock.json").read_text())
    for rel,row in lock["source_files"].items():
        if hashlib.sha256((path/rel).read_bytes()).hexdigest()!=row["sha256"]:
            raise ValueError("locked Hepta author/compiler source differs: "+rel)
    if hashlib.sha256((path/"tools/generate_hia_selfhost.py").read_bytes()).hexdigest()!=AUTHOR_SHA256:
        raise ValueError("authoring SSA helper changed")
    sys.path.insert(0,str(path))
    from tools.generate_hia_selfhost import Builder,compact_authoring_cfg
    from hepta.hia_agent_assembly import render_assembly
    return path,Builder,compact_authoring_cfg,render_assembly
def make_builder(Builder):
    class SegmentBuilder(Builder):
        def expr(self,e):
            if isinstance(e,ast.Name) and e.id in CONSTANTS:return self.c(CONSTANTS[e.id])
            if isinstance(e,ast.UnaryOp) and isinstance(e.op,ast.Not):
                return self.op("bool.not",[self.expr(e.operand)],"bool")
            if isinstance(e,ast.BinOp) and isinstance(e.op,(ast.FloorDiv,ast.Mod)):
                return self.op("int.div.checked" if isinstance(e.op,ast.FloorDiv) else "int.rem.checked",
                    [self.expr(e.left),self.expr(e.right)],"u64")
            if isinstance(e,ast.Call) and isinstance(e.func,ast.Name) and e.func.id=="copy_range":
                args=[self.expr(x) for x in e.args]
                return self.op("buffer.copy_range",args[:2]+[self.cast(x,"usize") for x in args[2:]])
            return super().expr(e)
    return SegmentBuilder
def local_f():
    spec=importlib.util.spec_from_file_location("_segment_alnum_author",HERE/"generate_alnum.py")
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module.F
def extra_assembly():
    F=local_f();out=[]
    f=F("_pc_tsm_decode",[("p","readbuf"),("i","u64")],["u64"])
    cp,n=f.call(("u32","usize"),"_pc_text_next",["p",f.cast("usize","i")])
    value=f.binary("u64","bit.or",f.binary("u64","int.shl.checked",f.cast("u64",n),f.c("u64",32)),f.cast("u64",cp))
    f.ret(value);out.append(f.text())
    f=F("_pc_tsm_klass",[("cp","u64")],["u64"])
    x=f.call("u32","pc_text_alnum_class",[f.cast("u32","cp")]);f.ret(f.cast("u64",x));out.append(f.text())
    f=F("_pc_tsm_fold",[("cp","u64"),("mode","u64")],["u64"])
    x=f.call("u32","pc_text_alnum_fold_scalar",[f.cast("u32","cp"),f.cast("u32","mode")]);f.ret(f.cast("u64",x));out.append(f.text())
    f=F("_pc_tsm_valid_utf8",[("p","readbuf"),("b","u64"),("e","u64")],["u64"])
    x=f.call("u32","pc_utf8_validate_range",["p",f.cast("usize","b"),f.cast("usize","e")]);f.ret(f.cast("u64",x));out.append(f.text())
    for public,target,params in [
        ("pc_text_segment_map_create","create",[("p","readbuf"),("s","mutbuf"),("w","mutbuf")]),
        ("pc_text_segment_map_belongs","public_belongs",[("s","readbuf"),("q","readbuf")]),
        ("pc_text_segment_map_snapshot","public_snapshot",[("s","readbuf"),("o","mutbuf")]),
        ("pc_text_segment_map_default_packet","default_packet",[("o","mutbuf")])]:
        f=F(public,params,["u32"]);v=f.call("u64","_pc_tsm_"+target,[n for n,t in params]);f.ret(f.cast("u32",v));out.append(f.text())
    f=F("pc_text_segment_map_advance",[("s","mutbuf"),("q","readbuf"),("w","mutbuf")],["u32"])
    v=f.op("readbuf","borrow.read",["s"])
    result=f.call("u64","_pc_tsm_prepare_update",[v,"q","w"])
    f.lines.append("  _ = loan.end("+v+")")
    f.branch(f.compare("eq",result,f.c("u64",0)),("commit",["s","w"]),("error",[result]))
    d=f.block("commit",[("s","mutbuf"),("w","mutbuf")])
    v=f.op("readbuf","borrow.read",[d["w"]])
    result=f.call("u64","_pc_tsm_commit",[d["s"],v])
    f.lines.append("  _ = loan.end("+v+")")
    f.ret(f.cast("u32",result))
    d=f.block("error",[("e","u64")]);f.ret(f.cast("u32",d["e"]));out.append(f.text())
    for public in ("pc_text_segment_map_reset","pc_text_segment_map_clear"):
        f=F(public,[("s","mutbuf")],["u32"])
        v=f.op("readbuf","borrow.read",["s"])
        result=f.call("u64","_pc_tsm_state_valid",[v])
        f.lines.append("  _ = loan.end("+v+")")
        f.branch(f.compare("eq",result,f.c("u64",0)),("write",["s"]),("error",[result]))
        d=f.block("write",[("s","mutbuf")])
        if public.endswith("reset"):
            result=f.call("u64","_pc_tsm_reset_impl",[d["s"]]);f.ret(f.cast("u32",result))
        else:
            n=f.call("u64","_pc_tsm_getm",[d["s"],f.c("u64",8)])
            f.lines.append("  _ = buffer.fill_range("+",".join([d["s"],f.c("usize",0),f.cast("usize",n),f.c("u8",0)])+")")
            f.ret(f.c("u32",0))
        d=f.block("error",[("e","u64")]);f.ret(f.cast("u32",d["e"]));out.append(f.text())
    return "".join(out)

def generate(hepta):
    _,Builder,compact,render=locked_toolchain(hepta)
    from hepta.hia_agent_assembly import _parse_assembly_document
    source=(HERE/"segment_map_core.py").read_text()
    nodes=[n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)]
    names={n.name:"_pc_tsm_"+n.name for n in nodes}
    names.update({name:"_pc_tsm_"+name for name in FOREIGN})
    sigs={n.name:([a.annotation.id for a in n.args.args],n.returns.id) for n in nodes}
    sigs.update(FOREIGN)
    cls=make_builder(Builder)
    functions=[]
    for node in nodes:
        builder=cls(node,names,sigs)
        builder.statements(node.body)
        functions.append(dict(name=names[node.name],params=[builder.param(p) for p in builder.params],
          returns=[builder.returns],effects=["read","write","trap"],entry="b0",blocks=builder.blocks))
    extra=_parse_assembly_document("hia-asm.v1 hepta.hia.program.v8 segment_extra\n"+extra_assembly())
    functions.extend(extra["functions"])
    own={f["name"] for f in functions}
    dependencies=[]
    for relative in ("protocol/utf8.hia","text/markup.hia","text/alnum.hia"):
        dependencies.extend(_parse_assembly_document((ROOT/"hia"/relative).read_text())["functions"])
    doc=dict(schema="hepta.hia.program.v8",module="pipecat_text_segment_map",functions=dependencies+functions)
    doc=compact(doc)
    assembly=render(doc)
    total_lines=len(assembly.splitlines())
    total_functions=len(doc["functions"])
    if total_lines>16384 or total_functions>128:
        raise ValueError(f"unchanged native profile exceeded: {total_functions} functions / {total_lines} lines")
    out=[assembly.splitlines()[0]]
    keep=False
    for line in assembly.splitlines()[1:]:
        if line.startswith("fn "):keep=line[3:line.index("(")] in own
        if keep:out.append(line)
    text="\n".join(out)+"\n"
    exact_lines=len(out)+sum(len((ROOT/"hia"/relative).read_text().splitlines())-1
        for relative in ("protocol/utf8.hia","text/markup.hia","text/alnum.hia"))
    if exact_lines>16384:raise ValueError("unchanged dependency assembly exceeds native line budget")
    abi=json.dumps(dict(schema="pipecat.hia.abi.v1",dependencies=["text/alnum"],
        borrowed_exports=[dict(name=name,max_extent=1048576) for name in PUBLIC]),indent=2)+"\n"
    return text,abi,dict(module_functions=len(own),module_lines=len(out),
        closure_functions=total_functions,closure_lines=exact_lines,compacted_closure_lines=total_lines,
        max_block_parameters=max(len(b["params"]) for f in doc["functions"] for b in f["blocks"]))
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--hepta",default=os.environ.get("PIPECAT_HEPTA_ROOT"))
    p.add_argument("--check",action="store_true")
    a=p.parse_args()
    if not a.hepta:p.error("--hepta or PIPECAT_HEPTA_ROOT is required")
    hia,abi,budget=generate(a.hepta)
    for path,value in ((HERE/"segment_map.hia",hia),(HERE/"segment_map.abi.json",abi)):
        if a.check:
            if path.read_text()!=value:raise ValueError("generated file differs: "+str(path))
        else:path.write_text(value)
    print(json.dumps(dict(status="PASS",**budget)),flush=True)
if __name__=="__main__":main()
