#!/usr/bin/env python3
"""Emit native alnum utilities from exact original Unicode scalar data."""
from __future__ import annotations
import argparse
import hashlib
import json
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DATA = HERE / "data/alnum_unicode.json"
MAX = (1 << 32)-1
ERROR, SMALL, PROFILE, ARGUMENT = 0x80000001,0x80000002,0x80000003,0x80000004
EXPECTED_VERSIONS = {"original_categories":"15.0.0","rust_lowercase":"17.0.0",
                     "unicode_normalization_nfd":"17.0.0"}

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def original_categories(data):
    if data["schema"] != "pipecat.hia.alnum-unicode.v1" or data["unicode_versions"] != EXPECTED_VERSIONS:
        raise ValueError("alnum Unicode data version changed")
    if data["scalar_count"] != 1112064 or data["rust_release"] != "1.98.0":
        raise ValueError("incomplete original scalar qualification")
    for name,expected in data["original_sources"].items():
        if digest(ROOT/name) != expected:
            raise ValueError("original source changed: "+name)
    if digest(ROOT/"rust/Cargo.lock") != data["original_lock_sha256"]:
        raise ValueError("original normalization dependency lock changed")
    source = (ROOT/"rust/crates/pipecat-text/src/unicode_categories.rs").read_text()
    if 'UNICODE_VERSION: &str = "15.0.0"' not in source:
        raise ValueError("original category database changed")
    result = {}
    for name in ("LETTER","NUMBER","PUNCTUATION"):
        found = re.search(r"const "+name+r":[^=]+=\s*&\[(.*?)\];",source,re.S)
        if not found:raise ValueError("missing original category "+name)
        rows = [(int(a,16),int(b,16)) for a,b in re.findall(
            r"\(0x([0-9a-f]+), 0x([0-9a-f]+)\)",found.group(1))]
        if not rows or any(not 0<=a<=b<=0x10ffff for a,b in rows):
            raise ValueError("invalid category ranges")
        if any(b>=c for (_,b),(c,_) in zip(rows,rows[1:])):
            raise ValueError("unsorted original category ranges")
        result[name] = rows
    return result

def fold_groups(rows):
    """Losslessly group constant or affine outputs at stride one or two."""
    result,at = [],0
    while at<len(rows):
        start,mapped = rows[at];choices=[]
        for step in (1,2):
            for kind in ("offset","constant"):
                end,last = at+1,start
                value = mapped-start if kind=="offset" else mapped
                while end<len(rows):
                    cp,to = rows[end]
                    if cp-last!=step or (to-cp if kind=="offset" else to)!=value:break
                    last,end = cp,end+1
                choices.append((end-at,kind=="constant",-step,end,last,step,kind,value))
        _,_,_,end,last,step,kind,value = max(choices)
        result.append((start,last,(kind,value,step,start%step)));at=end
    return result

def partition(ranges,default):
    """Cover the u32 domain with adjacent value segments and shared leaves."""
    result,cursor = [],0
    def add(lo,hi,value):
        if lo>hi:return
        if result and result[-1][1]+1==lo and result[-1][2]==value:
            result[-1] = (result[-1][0],hi,value)
        else:result.append((lo,hi,value))
    for lo,hi,value in ranges:
        if not cursor<=lo<=hi<=MAX:raise ValueError("overlapping tree intervals")
        add(cursor,lo-1,default);add(lo,hi,value);cursor=hi+1
    add(cursor,MAX,default)
    return result

def decision_tree(name,ranges,default,folding=False):
    segments=partition(ranges,default)
    unique=list(dict.fromkeys(value for _,_,value in segments))
    numbers={value:i for i,value in enumerate(unique)}
    result_type="u32" if folding else "u64"
    lines=[f"fn {name}(key:u32) -> ({result_type}) effects() entry(entry)",
           "block entry(key:u32)"]
    def destination(lo,hi,key):
        return (f"v{numbers[segments[lo][2]]}({key})" if lo==hi
                else f"n{(lo+hi)//2}({key})")
    lines.append("  jump "+destination(0,len(segments)-1,"key"))
    def visit(lo,hi):
        if lo==hi:return
        mid=(lo+hi)//2
        lines.extend([f"block n{mid}(n{mid}_key:u32)",
            f'  n{mid}_limit:u32 = const() {{"value":{segments[mid][1]}}}',
            f"  n{mid}_left:bool = compare.le(n{mid}_key,n{mid}_limit)",
            f"  branch n{mid}_left "+destination(lo,mid,f"n{mid}_key")+" "
                +destination(mid+1,hi,f"n{mid}_key")])
        visit(lo,mid);visit(mid+1,hi)
    visit(0,len(segments)-1)
    for value,index in numbers.items():
        p=f"v{index}";lines.append(f"block {p}({p}_key:u32)")
        if not folding:
            lines.extend([f'  {p}_value:u64 = const() {{"value":{value}}}',f"  ret({p}_value)"])
            continue
        kind,number,step,parity=value
        if kind=="identity":
            lines.append(f"  ret({p}_key)");continue
        lines.append(f'  {p}_number:u32 = const() {{"value":{number & MAX}}}')
        candidate=p+"_number"
        if kind=="offset":
            candidate=p+"_changed"
            lines.append(f"  {candidate}:u32 = int.add.wrap({p}_key,{p}_number)")
        if step==2:
            lines.extend([f'  {p}_one:u32 = const() {{"value":1}}',
                          f'  {p}_wanted:u32 = const() {{"value":{parity}}}',
                          f"  {p}_parity:u32 = bit.and({p}_key,{p}_one)",
                          f"  {p}_matches:bool = compare.eq({p}_parity,{p}_wanted)",
                          f"  {p}_result:u32 = select({p}_matches,{candidate},{p}_key)"])
            candidate=p+"_result"
        lines.append(f"  ret({candidate})")
    return "\n".join(lines+["end",""]),len(segments),len(unique)

class F:
    """Explicit SSA/CFG emitter; no source-language or runtime evaluator."""
    def __init__(self,name,params,returns,effects="read,write,trap"):
        self.name,self.params,self.i=name,params,0
        self.lines=[f"fn {name}("+",".join(n+":"+t for n,t in params)+") -> ("+
                    ",".join(returns)+f") effects({effects}) entry(entry)",
                    "block entry("+",".join(n+":"+t for n,t in params)+")"]
        self.args={name:name for name,_ in params}
    def block(self,label,params):
        result={name:label+"__"+name for name,_ in params}
        self.lines.append("block "+label+"("+",".join(result[n]+":"+t for n,t in params)+")")
        return result
    def op(self,typ,operation,args=(),attributes=None):
        types=[typ] if isinstance(typ,str) else list(typ);names=[]
        for t in types:
            self.i+=1;names.append("v"+str(self.i))
        tail="" if attributes is None else " "+json.dumps(attributes,separators=(",",":"))
        self.lines.append("  "+",".join(n+":"+t for n,t in zip(names,types))+
                          " = "+operation+"("+",".join(args)+")"+tail)
        return names[0] if isinstance(typ,str) else tuple(names)
    def c(self,typ,value):return self.op(typ,"const",attributes={"value":value})
    def call(self,typ,name,args):return self.op(typ,"call",args,{"function":name})
    def cast(self,typ,value):return self.op(typ,"int.cast",[value],{"mode":"wrap"})
    def compare(self,kind,a,b):return self.op("bool","compare."+kind,[a,b])
    def binary(self,typ,kind,a,b):return self.op(typ,kind,[a,b])
    def select(self,typ,condition,a,b):return self.op(typ,"select",[condition,a,b])
    def not_(self,value):return self.op("bool","bool.not",[value])
    def and_(self,a,b):return self.binary("bool","bool.and",a,b)
    def or_(self,a,b):return self.binary("bool","bool.or",a,b)
    def edge(self,label,args):return label+"("+",".join(args)+")"
    def jump(self,label,args=()):self.lines.append("  jump "+self.edge(label,args))
    def branch(self,condition,left,right):
        self.lines.append("  branch "+condition+" "+self.edge(*left)+" "+self.edge(*right))
    def ret(self,*result):self.lines.append("  ret("+",".join(result)+")")
    def store(self,out,at,value):self.lines.append("  _ = buffer.store("+",".join((out,at,value))+")")
    def copy(self,out,src,dest,start,length):
        self.lines.append("  _ = buffer.copy_range("+",".join((out,src,dest,start,length))+")")
    def text(self):return "\n".join(self.lines+["end",""])

def values(state,params,**updates):
    updated=dict(state,**updates)
    return [updated[name] for name,_ in params]

def core():
    functions=[]
    def done(f):functions.append(f.text())
    f=F("_pc_alnum_valid",[("cp","u32")],["bool"],"")
    cp=f.args["cp"]
    high=f.compare("le",cp,f.c("u32",0x10ffff))
    surrogate=f.and_(f.compare("ge",cp,f.c("u32",0xd800)),f.compare("le",cp,f.c("u32",0xdfff)))
    f.ret(f.and_(high,f.not_(surrogate)));done(f)

    f=F("_pc_alnum_kind",[("cp","u32")],["u32"],"trap")
    cp=f.args["cp"];page=f.binary("u32","int.shr.checked",cp,f.c("u32",5))
    word=f.call("u64","_pc_alnum_category_page",[page])
    index=f.binary("u32","bit.and",cp,f.c("u32",31))
    shift=f.binary("u32","int.mul.wrap",index,f.c("u32",2))
    shifted=f.binary("u64","int.shr.checked",word,f.cast("u64",shift))
    f.ret(f.cast("u32",f.binary("u64","bit.and",shifted,f.c("u64",3))));done(f)

    f=F("pc_text_alnum_unicode_version",[],["u32"],"")
    f.ret(f.c("u32",150000));done(f)

    f=F("pc_text_alnum_class",[("cp","u32")],["u32"])
    cp=f.args["cp"];ok=f.call("bool","_pc_alnum_valid",[cp])
    f.branch(ok,("valid",[cp]),("invalid",[]))
    v=f.block("valid",[("cp","u32")]);kind=f.call("u32","_pc_alnum_kind",[v["cp"]])
    flags=f.select("u32",f.compare("eq",kind,f.c("u32",3)),f.c("u32",4),kind)
    ws=f.call("bool","pc_text_markup_whitespace",[v["cp"]])
    flags=f.binary("u32","bit.or",flags,f.select("u32",ws,f.c("u32",8),f.c("u32",0)))
    f.ret(flags)
    f.block("invalid",[]);f.ret(f.c("u32",ERROR));done(f)

    pair=[("cp","u32"),("mode","u32")]
    f=F("_pc_alnum_scalar",pair,["u32"])
    cp,mode=f.args["cp"],f.args["mode"]
    f.branch(f.compare("eq",mode,f.c("u32",0)),("typography",[cp]),("kind",[cp,mode]))
    v=f.block("typography",[("cp","u32")]);f.ret(f.call("u32","_pc_alnum_typography",[v["cp"]]))
    v=f.block("kind",pair);kind=f.call("u32","_pc_alnum_kind",[v["cp"]])
    f.branch(f.compare("eq",v["mode"],f.c("u32",1)),("matching",[v["cp"],kind]),("filtered",[v["cp"],kind]))
    v=f.block("matching",[("cp","u32"),("kind","u32")])
    f.branch(f.compare("eq",v["kind"],f.c("u32",1)),("accent",[v["cp"]]),("finish",[v["cp"]]))
    v=f.block("accent",[("cp","u32")]);mapped=f.call("u32","_pc_alnum_fold",[v["cp"]]);f.jump("finish",[mapped])
    v=f.block("finish",[("cp","u32")]);f.ret(f.call("u32","_pc_alnum_typography",[v["cp"]]))
    v=f.block("filtered",[("cp","u32"),("kind","u32")])
    yes=f.and_(f.compare("ne",v["kind"],f.c("u32",0)),f.compare("ne",v["kind"],f.c("u32",3)))
    f.branch(yes,("alnum",[v["cp"]]),("empty",[]))
    v=f.block("alnum",[("cp","u32")]);f.ret(f.call("u32","_pc_alnum_fold",[v["cp"]]))
    f.block("empty",[]);f.ret(f.c("u32",MAX));done(f)

    f=F("pc_text_alnum_fold_scalar",pair,["u32"])
    cp,mode=f.args["cp"],f.args["mode"]
    f.branch(f.call("bool","_pc_alnum_valid",[cp]),("mode",[cp,mode]),("invalid",[]))
    v=f.block("mode",pair);f.branch(f.compare("le",v["mode"],f.c("u32",2)),("apply",values(v,pair)),("argument",[]))
    v=f.block("apply",pair);f.ret(f.call("u32","_pc_alnum_scalar",values(v,pair)))
    f.block("invalid",[]);f.ret(f.c("u32",ERROR))
    f.block("argument",[]);f.ret(f.c("u32",ARGUMENT));done(f)

    f=F("_pc_alnum_size",[("cp","u32")],["usize"],"")
    cp=f.args["cp"];one,two,three,four=[f.c("usize",n) for n in (1,2,3,4)]
    n=f.select("usize",f.compare("le",cp,f.c("u32",65535)),three,four)
    n=f.select("usize",f.compare("le",cp,f.c("u32",2047)),two,n)
    f.ret(f.select("usize",f.compare("le",cp,f.c("u32",127)),one,n));done(f)

    ep=[("out","mutbuf"),("at","usize"),("cp","u32"),("emit","bool")]
    f=F("_pc_alnum_emit",ep,["usize"])
    o,a,cp,e=[f.args[n] for n,_ in ep]
    size=f.call("usize","_pc_alnum_size",[cp]);end=f.binary("usize","int.add.wrap",a,size)
    q=[("out","mutbuf"),("at","usize"),("cp","u32"),("size","usize"),("end","usize")]
    f.branch(e,("write",[o,a,cp,size,end]),("done",[end]))
    v=f.block("write",q);f.branch(f.compare("eq",v["size"],f.c("usize",1)),("one",values(v,q)),("multi",values(v,q)))
    v=f.block("one",q);f.store(v["out"],v["at"],f.cast("u8",v["cp"]));f.jump("done",[v["end"]])
    v=f.block("multi",q);f.branch(f.compare("eq",v["size"],f.c("usize",2)),("two",values(v,q)),("large",values(v,q)))
    for label,width,lead in (("two",2,0xc0),("three",3,0xe0),("four",4,0xf0)):
        v=f.block(label,q)
        for index in range(width):
            shift=6*(width-1-index)
            byte=v["cp"] if shift==0 else f.binary("u32","int.shr.checked",v["cp"],f.c("u32",shift))
            if index:byte=f.binary("u32","bit.and",byte,f.c("u32",63))
            byte=f.binary("u32","bit.or",byte,f.c("u32",lead if index==0 else 128))
            at=v["at"] if index==0 else f.binary("usize","int.add.wrap",v["at"],f.c("usize",index))
            f.store(v["out"],at,f.cast("u8",byte))
        f.jump("done",[v["end"]])
    v=f.block("large",q);f.branch(f.compare("eq",v["size"],f.c("usize",3)),("three",values(v,q)),("four",values(v,q)))
    v=f.block("done",[("end","usize")]);f.ret(v["end"]);done(f)

    initial=[("src","readbuf"),("out","mutbuf"),("mode","u32"),("emit","bool")]
    state=initial+[("n","usize"),("at","usize"),("dest","usize"),("ts","usize"),("te","usize"),("found","bool")]
    f=F("_pc_alnum_render",initial,["usize"]);v=f.args
    n=f.op("usize","buffer.len",[v["src"]]);zero=f.c("usize",0)
    f.branch(f.compare("eq",v["mode"],f.c("u32",2)),("tags",values(v,initial)+[n,zero]),("plain",values(v,initial)+[n,zero]))
    prep=initial+[("n","usize"),("zero","usize")]
    v=f.block("tags",prep);ts,te,found=f.call(["usize","usize","bool"],"_pc_markup_next_tag",[v["src"],v["zero"]])
    f.jump("loop",values(v,initial)+[v["n"],v["zero"],v["zero"],ts,te,found])
    v=f.block("plain",prep);false=f.c("bool",False)
    f.jump("loop",values(v,initial)+[v["n"],v["zero"],v["zero"],v["n"],v["n"],false])
    v=f.block("loop",state)
    f.branch(f.compare("lt",v["at"],v["n"]),("step",values(v,state)),("done",[v["dest"]]))
    v=f.block("step",state)
    f.branch(f.and_(v["found"],f.compare("eq",v["at"],v["ts"])),("skip",values(v,state)),("scalar",values(v,state)))
    v=f.block("skip",state);ts,te,found=f.call(["usize","usize","bool"],"_pc_markup_next_tag",[v["src"],v["te"]])
    f.jump("loop",values(v,state,at=v["te"],ts=ts,te=te,found=found))
    v=f.block("scalar",state);cp,nxt=f.call(["u32","usize"],"_pc_text_next",[v["src"],v["at"]])
    mapped=f.call("u32","_pc_alnum_scalar",[cp,v["mode"]])
    more=state+[("next","usize"),("mapped","u32")]
    f.branch(f.compare("eq",mapped,f.c("u32",MAX)),("loop",values(v,state,at=nxt)),("emit",values(v,state)+[nxt,mapped]))
    v=f.block("emit",more);dest=f.call("usize","_pc_alnum_emit",[v["out"],v["dest"],v["mapped"],v["emit"]])
    f.jump("loop",values(v,state,at=v["next"],dest=dest))
    v=f.block("done",[("dest","usize")]);f.ret(v["dest"]);done(f)

    for name,mode in (("pc_text_fold_typography",0),("pc_text_fold_for_matching",1),("pc_text_alnum_only",2)):
        p=[("src","readbuf"),("out","mutbuf")];f=F(name,p,["u32"]);v=f.args
        valid=f.call("u32","pc_utf8_validate",[v["src"]])
        f.branch(f.compare("eq",valid,f.c("u32",0)),("size",values(v,p)),("invalid",[]))
        v=f.block("size",p);needed=f.call("usize","_pc_alnum_render",[v["src"],v["out"],f.c("u32",mode),f.c("bool",False)])
        f.branch(f.compare("le",needed,f.c("usize",1<<20)),("capacity",values(v,p)+[needed]),("profile",[]))
        q=p+[("needed","usize")];v=f.block("capacity",q);cap=f.op("usize","buffer.len",[v["out"]])
        f.branch(f.compare("le",v["needed"],cap),("write",values(v,p)),("small",[]))
        v=f.block("write",p);result=f.call("usize","_pc_alnum_render",[v["src"],v["out"],f.c("u32",mode),f.c("bool",True)])
        f.ret(f.cast("u32",result))
        for label,error in (("invalid",ERROR),("small",SMALL),("profile",PROFILE)):
            f.block(label,[]);f.ret(f.c("u32",error))
        done(f)

    p=[("src","readbuf")];s=p+[("n","usize"),("at","usize"),("keep","usize")]
    f=F("_pc_alnum_trim_end",p,["usize"]);src=f.args["src"];n=f.op("usize","buffer.len",[src]);zero=f.c("usize",0)
    f.jump("loop",[src,n,zero,zero])
    v=f.block("loop",s);f.branch(f.compare("lt",v["at"],v["n"]),("step",values(v,s)),("done",[v["keep"]]))
    v=f.block("step",s);cp,nxt=f.call(["u32","usize"],"_pc_text_next",[v["src"],v["at"]])
    kind=f.call("u32","_pc_alnum_kind",[cp])
    keep=f.select("usize",f.compare("eq",kind,f.c("u32",3)),v["keep"],nxt)
    f.jump("loop",values(v,s,at=nxt,keep=keep))
    v=f.block("done",[("keep","usize")]);f.ret(v["keep"]);done(f)

    p=[("src","readbuf"),("out","mutbuf")];f=F("pc_text_strip_trailing_punctuation",p,["u32"]);v=f.args
    valid=f.call("u32","pc_utf8_validate",[v["src"]])
    f.branch(f.compare("eq",valid,f.c("u32",0)),("size",values(v,p)),("invalid",[]))
    v=f.block("size",p);needed=f.call("usize","_pc_alnum_trim_end",[v["src"]]);cap=f.op("usize","buffer.len",[v["out"]])
    f.branch(f.compare("le",needed,cap),("write",values(v,p)+[needed]),("small",[]))
    v=f.block("write",p+[("needed","usize")]);z=f.c("usize",0)
    f.copy(v["out"],v["src"],z,z,v["needed"]);f.ret(f.cast("u32",v["needed"]))
    f.block("invalid",[]);f.ret(f.c("u32",ERROR))
    f.block("small",[]);f.ret(f.c("u32",SMALL));done(f)

    p=[("src","readbuf")];s=p+[("n","usize"),("at","usize"),("ts","usize"),("te","usize"),("found","bool")]
    f=F("pc_text_has_alnum",p,["u32"]);src=f.args["src"];valid=f.call("u32","pc_utf8_validate",[src])
    f.branch(f.compare("eq",valid,f.c("u32",0)),("start",[src]),("invalid",[]))
    v=f.block("start",p);n=f.op("usize","buffer.len",[v["src"]]);z=f.c("usize",0)
    ts,te,found=f.call(["usize","usize","bool"],"_pc_markup_next_tag",[v["src"],z])
    f.jump("loop",[v["src"],n,z,ts,te,found])
    v=f.block("loop",s);f.branch(f.compare("lt",v["at"],v["n"]),("step",values(v,s)),("no",[]))
    v=f.block("step",s);f.branch(f.and_(v["found"],f.compare("eq",v["at"],v["ts"])),("skip",values(v,s)),("scalar",values(v,s)))
    v=f.block("skip",s);ts,te,found=f.call(["usize","usize","bool"],"_pc_markup_next_tag",[v["src"],v["te"]])
    f.jump("loop",values(v,s,at=v["te"],ts=ts,te=te,found=found))
    v=f.block("scalar",s);cp,nxt=f.call(["u32","usize"],"_pc_text_next",[v["src"],v["at"]]);kind=f.call("u32","_pc_alnum_kind",[cp])
    yes=f.and_(f.compare("ne",kind,f.c("u32",0)),f.compare("ne",kind,f.c("u32",3)))
    f.branch(yes,("yes",[]),("loop",values(v,s,at=nxt)))
    for label,value in (("yes",1),("no",0),("invalid",ERROR)):
        f.block(label,[]);f.ret(f.c("u32",value))
    done(f)

    p=[("src","readbuf"),("start","u64"),("amount","u64"),("alnum","bool")]
    seek=[("src","readbuf"),("n","usize"),("start","u64"),("amount","u64"),("alnum","bool"),("at","usize"),("pos","u64")]
    loop=[("src","readbuf"),("n","usize"),("amount","u64"),("alnum","bool"),("at","usize"),("pos","u64"),("count","u64"),("none","bool")]
    f=F("_pc_alnum_advance",p,["u64"]);v=f.args;n=f.op("usize","buffer.len",[v["src"]])
    f.jump("seek",[v["src"],n,v["start"],v["amount"],v["alnum"],f.c("usize",0),f.c("u64",0)])
    v=f.block("seek",seek)
    more=f.and_(f.compare("lt",v["at"],v["n"]),f.compare("lt",v["pos"],v["start"]))
    f.branch(more,("seekstep",values(v,seek)),("boundary",values(v,seek)))
    v=f.block("seekstep",seek);cp,nxt=f.call(["u32","usize"],"_pc_text_next",[v["src"],v["at"]])
    pos=f.binary("u64","int.add.wrap",v["pos"],f.c("u64",1));f.jump("seek",values(v,seek,at=nxt,pos=pos))
    v=f.block("boundary",seek)
    f.branch(f.compare("lt",v["pos"],v["start"]),("result",[v["start"]]),
             ("loop",[v["src"],v["n"],v["amount"],v["alnum"],v["at"],v["pos"],f.c("u64",0),f.c("bool",False)]))
    v=f.block("loop",loop)
    more=f.and_(f.compare("lt",v["at"],v["n"]),f.compare("lt",v["count"],v["amount"]))
    f.branch(more,("step",values(v,loop)),("finish",values(v,loop)))
    v=f.block("step",loop);cp,nxt=f.call(["u32","usize"],"_pc_text_next",[v["src"],v["at"]])
    opening=loop+[("next","usize")]
    plain=loop+[("cp","u32"),("next","usize")]
    f.branch(f.compare("eq",cp,f.c("u32",60)),("opening",values(v,loop)+[nxt]),("plain",values(v,loop)+[cp,nxt]))
    v=f.block("plain",plain);kind=f.call("u32","_pc_alnum_kind",[v["cp"]])
    yes=f.and_(f.compare("ne",kind,f.c("u32",0)),f.compare("ne",kind,f.c("u32",3)))
    yes=f.or_(f.not_(v["alnum"]),yes)
    count=f.binary("u64","int.add.wrap",v["count"],f.select("u64",yes,f.c("u64",1),f.c("u64",0)))
    pos=f.binary("u64","int.add.wrap",v["pos"],f.c("u64",1))
    f.jump("loop",values(v,loop,at=v["next"],pos=pos,count=count))
    v=f.block("opening",opening);pos=f.binary("u64","int.add.wrap",v["pos"],f.c("u64",1))
    scan=loop+[("after","usize"),("afterpos","u64"),("scan","usize"),("scanpos","u64")]
    f.branch(v["none"],("loop",values(v,loop,at=v["next"],pos=pos)),
             ("scan",values(v,loop)+[v["next"],pos,v["next"],pos]))
    v=f.block("scan",scan);f.branch(f.compare("lt",v["scan"],v["n"]),("scanstep",values(v,scan)),("missing",values(v,scan)))
    v=f.block("scanstep",scan);cp,nxt=f.call(["u32","usize"],"_pc_text_next",[v["src"],v["scan"]])
    pos=f.binary("u64","int.add.wrap",v["scanpos"],f.c("u64",1))
    f.branch(f.compare("eq",cp,f.c("u32",62)),("loop",values(v,loop,at=nxt,pos=pos)),
             ("scan",values(v,scan,scan=nxt,scanpos=pos)))
    v=f.block("missing",scan);f.jump("loop",values(v,loop,at=v["after"],pos=v["afterpos"],none=f.c("bool",True)))
    v=f.block("finish",loop);trail=[("src","readbuf"),("n","usize"),("at","usize"),("pos","u64")]
    f.branch(v["alnum"],("trail",values(v,trail)),("result",[v["pos"]]))
    v=f.block("trail",trail);f.branch(f.compare("lt",v["at"],v["n"]),("trailstep",values(v,trail)),("result",[v["pos"]]))
    v=f.block("trailstep",trail);cp,nxt=f.call(["u32","usize"],"_pc_text_next",[v["src"],v["at"]])
    kind=f.call("u32","_pc_alnum_kind",[cp])
    yes=f.and_(f.compare("ne",kind,f.c("u32",0)),f.compare("ne",kind,f.c("u32",3)))
    whitespace=f.call("bool","pc_text_markup_whitespace",[cp])
    stop=f.or_(f.compare("eq",cp,f.c("u32",60)),f.or_(yes,whitespace))
    pos=f.binary("u64","int.add.wrap",v["pos"],f.c("u64",1))
    f.branch(stop,("result",[v["pos"]]),("trail",values(v,trail,at=nxt,pos=pos)))
    v=f.block("result",[("pos","u64")]);f.ret(v["pos"]);done(f)

    p=[("out","mutbuf"),("value","u64")];f=F("_pc_alnum_store64",p,["u32"]);v=f.args
    for index in range(8):
        value=v["value"] if index==0 else f.binary("u64","int.shr.checked",v["value"],f.c("u64",index*8))
        f.store(v["out"],f.c("usize",index),f.cast("u8",value))
    f.ret(f.c("u32",0));done(f)
    for name,alnum in (("pc_text_advance_by_chars",False),("pc_text_advance_by_alnums",True)):
        p=[("src","readbuf"),("start","u64"),("amount","u64"),("out","mutbuf")]
        f=F(name,p,["u32"]);v=f.args;valid=f.call("u32","pc_utf8_validate",[v["src"]])
        f.branch(f.compare("eq",valid,f.c("u32",0)),("capacity",values(v,p)),("invalid",[]))
        v=f.block("capacity",p);cap=f.op("usize","buffer.len",[v["out"]])
        f.branch(f.compare("ge",cap,f.c("usize",8)),("advance",values(v,p)),("small",[]))
        v=f.block("advance",p);pos=f.call("u64","_pc_alnum_advance",[v["src"],v["start"],v["amount"],f.c("bool",alnum)])
        f.ret(f.call("u32","_pc_alnum_store64",[v["out"],pos]))
        f.block("invalid",[]);f.ret(f.c("u32",ERROR))
        f.block("small",[]);f.ret(f.c("u32",SMALL));done(f)
    return "\n".join(functions)

def materialize():
    data=json.loads(DATA.read_text());categories=original_categories(data)
    pages={}
    for name,value in (("LETTER",1),("NUMBER",2),("PUNCTUATION",3)):
        for lo,hi in categories[name]:
            for cp in range(lo,hi+1):
                page,index=divmod(cp,32);old=pages.get(page,0)
                if (old>>(index*2))&3:raise ValueError("original categories overlap")
                pages[page]=old|(value<<(index*2))
    ranges=[]
    for key,value in sorted(pages.items()):
        if ranges and ranges[-1][1]+1==key and ranges[-1][2]==value:
            ranges[-1]=(ranges[-1][0],key,value)
        else:ranges.append((key,key,value))
    folds=data["folds"]
    if (len(folds)!=1950 or any(not 0<=cp<=0x10ffff or not 0<=to<=0x10ffff or
        0xd800<=cp<=0xdfff or 0xd800<=to<=0xdfff or cp==to for cp,to in folds)
        or any(a[0]>=b[0] for a,b in zip(folds,folds[1:]))):
        raise ValueError("invalid or changed original fold map")
    for cp,_ in folds:
        kind=(pages.get(cp//32,0)>>((cp%32)*2))&3
        if kind not in (1,2):raise ValueError("fold map includes non-alnum input")
    identity=("identity",0,1,0)
    category_text,category_segments,category_leaves=decision_tree(
        "_pc_alnum_category_page",ranges,0)
    grouped=fold_groups(folds)
    fold_text,fold_segments,fold_leaves=decision_tree("_pc_alnum_fold",grouped,identity,True)
    typography=[(cp,cp,("constant",to,1,0)) for cp,to in sorted(
        {0x2018:39,0x2019:39,0x2bc:39,0x201c:34,0x201d:34,0x2013:45,0x2014:45}.items())]
    typography_text,_,_=decision_tree("_pc_alnum_typography",typography,identity,True)
    source="hia-asm.v1 hepta.hia.program.v8 pipecat_text_alnum\n"+category_text+"\n"+fold_text+"\n"+typography_text+"\n"+core()
    names=["pc_text_strip_trailing_punctuation","pc_text_fold_typography","pc_text_fold_for_matching",
           "pc_text_alnum_only","pc_text_has_alnum","pc_text_advance_by_chars","pc_text_advance_by_alnums"]
    abi=json.dumps({"schema":"pipecat.hia.abi.v1","dependencies":["text/markup"],
        "borrowed_exports":[{"name":name,"max_extent":1<<20} for name in names]},indent=2)+"\n"
    # Conservative closure count includes every dependency header. Never raise
    # the compiler's 128-function or 16,384-line admission limits.
    texts=[source];seen=set()
    def dependencies(name):
        if name in seen:return
        seen.add(name);path=HERE.parent/(name+".hia")
        contract=json.loads(path.with_suffix(".abi.json").read_text())
        for dependency in contract.get("dependencies",[]):dependencies(dependency)
        texts.append(path.read_text())
    dependencies("text/markup")
    functions=sum(sum(line.startswith("fn ") for line in text.splitlines()) for text in texts)
    lines=sum(len(text.splitlines()) for text in texts)
    if functions>128 or lines>16384:
        raise ValueError(f"compiler profile exceeded: {functions} functions, {lines} lines")
    stats=dict(module_functions=sum(line.startswith("fn ") for line in source.splitlines()),
        module_lines=len(source.splitlines()),closure_functions=functions,
        conservative_closure_lines=lines,category_segments=category_segments,
        category_shared_leaves=category_leaves,fold_groups=len(grouped),
        fold_segments=fold_segments,fold_shared_leaves=fold_leaves,data_sha256=digest(DATA))
    return source,abi,stats

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check",action="store_true");args=parser.parse_args()
    source,abi,stats=materialize()
    for filename,content in (("alnum.hia",source),("alnum.abi.json",abi)):
        path=HERE/filename
        if args.check:
            if path.read_text()!=content:raise ValueError("generated file changed: "+filename)
        else:path.write_text(content)
    print(json.dumps(dict(status="PASS",**stats),sort_keys=True),flush=True)

if __name__=="__main__":
    main()
