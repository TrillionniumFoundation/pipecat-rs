#!/usr/bin/env python3
"""Author allocation-free punctuation merging into admitted native HIA Core."""
from __future__ import annotations
import argparse,ast,json,os,sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(HERE))
import generate_segment_map as author

ARGUMENT,UTF8,PROFILE,SMALL=range(0x80001301,0x80001305)
CONSTANTS=dict(E_ARGUMENT=ARGUMENT,E_UTF8=UTF8,E_PROFILE=PROFILE,E_SMALL=SMALL)
FOREIGN={'decode':(['readbuf','u64'],'u64'),'klass':(['u64'],'u64'),
         'space':(['u64'],'u64'),'valid_utf8':(['readbuf','u64','u64'],'u64')}
PUBLIC=['pc_word_timestamps_size','pc_word_timestamps_write']

# This typed authoring text is lowered to ordinary HIA. It is never executed as
# the implementation or as a reference oracle.
CORE=r'''
def read32(p:readbuf,i:u64)->u64:
    value=0
    j=0
    while j<4:
        value=value | (byte(p,i+j) << (j*8))
        j=j+1
    return value

def read64(p:readbuf,i:u64)->u64:
    value=0
    j=0
    while j<8:
        value=value | (byte(p,i+j) << (j*8))
        j=j+1
    return value

def put32(p:mutbuf,i:u64,value:u64)->u64:
    j=0
    while j<4:
        store(p,i+j,(value >> (j*8)) & 255)
        j=j+1
    return 0

def put64(p:mutbuf,i:u64,value:u64)->u64:
    j=0
    while j<8:
        store(p,i+j,(value >> (j*8)) & 255)
        j=j+1
    return 0

def validate(rows:readbuf,pool:readbuf)->u64:
    if length(rows)%16!=0:
        return E_ARGUMENT
    at=0
    expanded=0
    while at<length(rows):
        b=read32(rows,at)
        n=read32(rows,at+4)
        if b>length(pool):
            return E_ARGUMENT
        if n>length(pool)-b:
            return E_ARGUMENT
        expanded=expanded+n
        at=at+16
    if expanded>1048576:
        return E_PROFILE
    at=0
    while at<length(rows):
        b=read32(rows,at)
        n=read32(rows,at+4)
        if valid_utf8(pool,b,b+n)!=0:
            return E_UTF8
        at=at+16
    return 0

def last_close(pool:readbuf,b:u64,e:u64)->u64:
    while e>b:
        e=e-1
        if byte(pool,e)==62:
            return e+1
    return b

def tag_end(pool:readbuf,b:u64,e:u64)->u64:
    while b<e:
        if byte(pool,b)==62:
            return b+1
        b=b+1
    return b

def has(pool:readbuf,b:u64,e:u64)->u64:
    last=last_close(pool,b,e)
    while b<e:
        pair=decode(pool,b)
        if (pair & 4294967295)==60 and b<last:
            close=tag_end(pool,b+1,last)
            if close>b+2:
                pair=(close << 32) | 4294967295
        cp=pair & 4294967295
        if cp!=4294967295:
            if (klass(cp) & 3)!=0:
                return 1
        b=pair >> 32
    return 0

def anchor(rows:readbuf,pool:readbuf,i:u64)->u64:
    while i<length(rows)//16:
        b=read32(rows,i*16)
        n=read32(rows,i*16+4)
        if has(pool,b,b+n)!=0:
            return i
        i=i+1
    return i

def lead(pool:readbuf,b:u64,e:u64)->u64:
    while b<e:
        pair=decode(pool,b)
        if space(pair & 4294967295)==0:
            return b
        b=pair >> 32
    return b

def group_length(rows:readbuf,pool:readbuf,first:u64,stop:u64)->u64:
    i=first
    total=0
    last=0
    while i<stop:
        b=read32(rows,i*16)
        e=b+read32(rows,i*16+4)
        if i==first:
            b=lead(pool,b,e)
        j=b
        while j<e:
            pair=decode(pool,j)
            nx=pair >> 32
            if space(pair & 4294967295)==0:
                last=total+nx-b
            j=nx
        total=total+e-b
        i=i+1
    return last

def group_copy(rows:readbuf,pool:readbuf,first:u64,stop:u64,out:mutbuf,dest:u64,remaining:u64)->u64:
    i=first
    while i<stop and remaining!=0:
        b=read32(rows,i*16)
        e=b+read32(rows,i*16+4)
        if i==first:
            b=lead(pool,b,e)
        n=choose(e-b<remaining,e-b,remaining)
        copy_range(out,pool,dest,b,n)
        remaining=remaining-n
        dest=dest+n
        i=i+1
    return dest

def measure(rows:readbuf,pool:readbuf)->u64:
    first=anchor(rows,pool,0)
    count=0
    size=0
    while first<length(rows)//16:
        stop=anchor(rows,pool,first+1)
        size=size+group_length(rows,pool,first,stop)
        count=count+1
        first=stop
    return (count << 32) | size

def publish(rows:readbuf,pool:readbuf,outrows:mutbuf,outpool:mutbuf)->u64:
    first=anchor(rows,pool,0)
    count=0
    size=0
    while first<length(rows)//16:
        stop=anchor(rows,pool,first+1)
        n=group_length(rows,pool,first,stop)
        put32(outrows,count*16,size)
        put32(outrows,count*16+4,n)
        put64(outrows,count*16+8,read64(rows,first*16+8))
        size=group_copy(rows,pool,first,stop,outpool,size,n)
        count=count+1
        first=stop
    return 0

def metadata(out:mutbuf,counts:u64)->u64:
    put32(out,0,1)
    put32(out,4,counts >> 32)
    put32(out,8,(counts >> 32)*16)
    put32(out,12,counts & 4294967295)
    return 0

def size(rows:readbuf,pool:readbuf,meta:mutbuf)->u64:
    result=validate(rows,pool)
    if result!=0:
        return result
    counts=measure(rows,pool)
    if length(meta)<16:
        return E_SMALL
    return metadata(meta,counts)

def write(rows:readbuf,pool:readbuf,outrows:mutbuf,outpool:mutbuf,meta:mutbuf)->u64:
    result=validate(rows,pool)
    if result!=0:
        return result
    counts=measure(rows,pool)
    if length(meta)<16 or length(outrows)<(counts >> 32)*16 or length(outpool)<(counts & 4294967295):
        return E_SMALL
    publish(rows,pool,outrows,outpool)
    return metadata(meta,counts)
'''

def extra():
    F=author.local_f();out=[]
    f=F('_pc_wts_decode',[('p','readbuf'),('i','u64')],['u64'])
    cp,n=f.call(('u32','usize'),'_pc_text_next',['p',f.cast('usize','i')])
    f.ret(f.binary('u64','bit.or',f.binary('u64','int.shl.checked',f.cast('u64',n),f.c('u64',32)),f.cast('u64',cp)))
    out.append(f.text())
    f=F('_pc_wts_klass',[('cp','u64')],['u64'])
    f.ret(f.cast('u64',f.call('u32','pc_text_alnum_class',[f.cast('u32','cp')])));out.append(f.text())
    f=F('_pc_wts_space',[('cp','u64')],['u64'])
    result=f.call('bool','pc_text_markup_whitespace',[f.cast('u32','cp')])
    not_separator=f.binary('bool','bool.or',f.compare('lt','cp',f.c('u64',28)),f.compare('gt','cp',f.c('u64',31)))
    value=f.binary('bool','bool.and',result,not_separator)
    f.ret(f.op('u64','select',[value,f.c('u64',1),f.c('u64',0)]));out.append(f.text())
    f=F('_pc_wts_valid_utf8',[('p','readbuf'),('b','u64'),('e','u64')],['u64'])
    f.ret(f.cast('u64',f.call('u32','pc_utf8_validate_range',['p',f.cast('usize','b'),f.cast('usize','e')])));out.append(f.text())
    for name,params in [('size',[('rows','readbuf'),('pool','readbuf'),('meta','mutbuf')]),
                        ('write',[('rows','readbuf'),('pool','readbuf'),('outrows','mutbuf'),('outpool','mutbuf'),('meta','mutbuf')])]:
        f=F('pc_word_timestamps_'+name,params,['u32'])
        f.ret(f.cast('u32',f.call('u64','_pc_wts_'+name,[p for p,_ in params])));out.append(f.text())
    return ''.join(out)

def generate(hepta):
    _,Builder,compact,render=author.locked_toolchain(hepta)
    from hepta.hia_agent_assembly import _parse_assembly_document
    base=author.make_builder(Builder)
    class TimestampBuilder(base):
        def expr(self,e):
            if isinstance(e,ast.Name) and e.id in CONSTANTS:return self.c(CONSTANTS[e.id])
            return super().expr(e)
    nodes=[node for node in ast.parse(CORE).body if isinstance(node,ast.FunctionDef)]
    names={node.name:'_pc_wts_'+node.name for node in nodes}
    names.update({name:'_pc_wts_'+name for name in FOREIGN})
    signatures={n.name:([a.annotation.id for a in n.args.args],n.returns.id) for n in nodes}
    signatures.update(FOREIGN)
    functions=[]
    for node in nodes:
        b=TimestampBuilder(node,names,signatures);b.statements(node.body)
        functions.append(dict(name=names[node.name],params=[b.param(p) for p in b.params],
                              returns=[b.returns],effects=['read','write','trap'],entry='b0',blocks=b.blocks))
    functions.extend(_parse_assembly_document('hia-asm.v1 hepta.hia.program.v8 word_timestamps_helpers\n'+extra())['functions'])
    own={f['name'] for f in functions};dependencies=['protocol/utf8','text/markup','text/alnum']
    previous=[]
    for name in dependencies:previous.extend(_parse_assembly_document((ROOT/'hia'/f'{name}.hia').read_text())['functions'])
    document=compact(dict(schema='hepta.hia.program.v8',module='pipecat_word_timestamps',functions=previous+functions))
    text=render(document);output=[text.splitlines()[0]];keep=False
    for line in text.splitlines()[1:]:
        if line.startswith('fn '):keep=line[3:line.index('(')] in own
        if keep:output.append(line)
    exact_lines=len(output)+sum(len((ROOT/'hia'/f'{name}.hia').read_text().splitlines())-1 for name in dependencies)
    count=len(document['functions'])
    if count>128 or exact_lines>16384:raise ValueError(f'unchanged native profile exceeded: {count} functions / {exact_lines} lines')
    abi=dict(schema='pipecat.hia.abi.v1',dependencies=['text/alnum'],
             borrowed_exports=[dict(name=name,max_extent=1048576) for name in PUBLIC])
    return '\n'.join(output)+'\n',json.dumps(abi,indent=2)+'\n',dict(module_functions=len(own),
        closure_functions=count,closure_lines=exact_lines,
        max_block_parameters=max(len(b['params']) for f in document['functions'] for b in f['blocks']))

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--hepta',default=os.environ.get('PIPECAT_HEPTA_ROOT'));p.add_argument('--check',action='store_true');a=p.parse_args()
    if not a.hepta:p.error('--hepta or PIPECAT_HEPTA_ROOT required')
    source,abi,budget=generate(a.hepta)
    for path,value in [(HERE/'word_timestamps.hia',source),(HERE/'word_timestamps.abi.json',abi)]:
        if a.check:
            if path.read_text()!=value:raise ValueError('generated source differs: '+str(path))
        else:path.write_text(value)
    print(json.dumps(dict(status='PASS',**budget)),flush=True)
if __name__=='__main__':main()
