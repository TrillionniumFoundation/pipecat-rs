#!/usr/bin/env python3
"""Author bounded WordCompletionTracker HIA without executing a hosted tracker."""
from __future__ import annotations
import argparse,ast,importlib.util,json,os,sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(HERE))
import generate_segment_map as segment
sys.path.insert(0,str(HERE.parent/'protocol'))
from generate_json_number_format import F,clear

TRACKER_BYTES=135424
SMALL,ARGUMENT,STATE,STALE,ALLOC=0x80000002,0x80000004,0x80000018,0x80000019,0x8000001a
CONSTANTS=dict(segment.CONSTANTS,TRACKER_BYTES=TRACKER_BYTES,TRACKER_MAGIC=0x31544357,
               SNAPSHOT_MAGIC=0x31534357,E_STALE=STALE,E_ALLOC=ALLOC)
PUBLIC=['pc_word_completion_'+s for s in ['new','from_map','snapshot','belongs','add','complete','reset','clear']]
def ccall(f,name,args):return f.call('_pc_tsm_'+name,args)
def rd(f,b,off,mutable=False):return ccall(f,'getm' if mutable else 'getr',[b,f.c(off)])
def length(f,b):return f.cast(f.op('buffer.len',[b],'usize'),'u64')
def loan(f,b,mutable=False):return f.op('borrow.mut' if mutable else 'borrow.read',[b],'mutbuf' if mutable else 'readbuf')
def end(f,*buffers):
    for b in buffers:f.op('loan.end',[b])
def cp(f,d,s,n):f.op('buffer.copy_range',[d,s,f.c(0,'usize'),f.c(0,'usize'),f.cast(n,'usize')])
def allocate(f,n):
    owner,ok=f.var(),f.var();f.lines.append('  '+owner+':buffer,'+ok+':bool = buffer.try_new('+f.cast(n,'usize')+')');return owner,ok
def cleanup(f,owners,result):
    for owner in reversed(owners):clear(f,owner)
    f.ret(f.cast(result,'u32'))
def eq(f,a,b):return f.cmp('eq',a,b)

def emit_event(out):
    types=['mutbuf','mutbuf','readbuf','u64','u64','u64','mutbuf']
    f=F('_pc_wct_event',types,'u32',alloc=True)
    t,m,q,g,op,present,o=f.p;tr,mr=loan(f,t),loan(f,m)
    mode=f.call('_pc_wct_prepare',[tr,mr,q,g,op,present])
    end(f,tr,mr)
    f.br(f.cmp('lt',mode,f.c(0x80000000)),'admitted',f.p+[mode],'return',[mode])
    a=f.block('admitted',types+['u64']);t,m,q,g,op,present,o,mode=a
    mr=loan(f,m)
    used,work,oldraw=rd(f,mr,8),f.add(f.c(288),rd(f,mr,104)),f.add(rd(f,mr,176),rd(f,mr,168));end(f,mr)
    f.j('allocate',*a,used,work,oldraw)
    base=types+['u64']*4
    a=f.block('allocate',base)
    owners=[]
    for i in range(3):
        n=[f.c(TRACKER_BYTES),a[-3],a[-2]][i]
        owner,ok=allocate(f,n);owners.append(owner)
        f.br(ok,'allocated'+str(i),a+owners,'fail'+str(i),owners)
        a=f.block('allocated'+str(i),base+['buffer']*(i+1));owners=a[len(base):];a=a[:len(base)]
    t,m,q,g,op,present,o,mode,used,work,oldraw=a;to,mo,wo=owners
    tr,mr=loan(f,t),loan(f,m);tw,mw=loan(f,to,True),loan(f,mo,True)
    cp(f,tw,tr,f.c(TRACKER_BYTES));cp(f,mw,mr,used);end(f,tr,mr,tw,mw)
    f.br(eq(f,mode,f.c(0)),'advance',a+owners,'update',a+owners)
    a=f.block('advance',base+['buffer']*3);args,owners=a[:len(base)],a[len(base):]
    t,m,q,g,op,present,o,mode,used,work,oldraw=args;to,mo,wo=owners
    mr,ww=loan(f,mo),loan(f,wo,True);ccall(f,'advance_impl',[mr,q,ww]);end(f,mr,ww)
    mw,wr=loan(f,mo,True),loan(f,wo);ccall(f,'commit',[mw,wr]);end(f,mw,wr)
    f.j('update',*a)
    a=f.block('update',base+['buffer']*3);args,owners=a[:len(base)],a[len(base):]
    t,m,q,g,op,present,o,mode,used,work,oldraw=args;to,mo,wo=owners
    tw,mr=loan(f,to,True),loan(f,mo)
    f.call('_pc_wct_update',[tw,mr,q,mode,present,oldraw]);end(f,tw,mr)
    tr,mr=loan(f,to),loan(f,mo)
    size=f.call('_pc_wct_snapshot',[tr,mr,o,f.c(0)]);end(f,tr,mr)
    f.br(f.cmp('le',size,length(f,o)),'publish',a+[size],'small',owners)
    a=f.block('publish',base+['buffer']*3+['u64']);args,owners,size=a[:len(base)],a[len(base):-1],a[-1]
    t,m,q,g,op,present,o,mode,used,work,oldraw=args;to,mo,wo=owners
    tr,mr=loan(f,to),loan(f,mo)
    f.call('_pc_wct_snapshot',[tr,mr,o,f.c(1)])
    cp(f,t,tr,f.c(TRACKER_BYTES));cp(f,m,mr,used);end(f,tr,mr)
    cleanup(f,owners,size)
    owners=f.block('small',['buffer']*3);cleanup(f,owners,f.c(SMALL))
    for i in range(3):
        owners=f.block('fail'+str(i),['buffer']*(i+1));cleanup(f,owners,f.c(ALLOC))
    result,=f.block('return',['u64']);f.ret(f.cast(result,'u32'));out.append(f.end())
    f=F('pc_word_completion_add',['mutbuf','mutbuf','u64','readbuf','mutbuf'],'u32',alloc=True)
    t,m,g,q,o=f.p;f.ret(f.call('_pc_wct_event',[t,m,q,g,f.c(0),f.c(1),o],'u32'));out.append(f.end())
    f=F('pc_word_completion_complete',['mutbuf','mutbuf','u64','u32','readbuf','mutbuf'],'u32',alloc=True)
    t,m,g,p,q,o=f.p;f.ret(f.call('_pc_wct_event',[t,m,q,g,f.c(1),f.cast(p,'u64'),o],'u32'));out.append(f.end())

def emit_new(out):
    types=['readbuf','u64','u32','mutbuf','mutbuf']
    f=F('pc_word_completion_new',types,'u32',alloc=True)
    p,g,display,t,m=f.p
    status=f.call('_pc_wct_packet',[p,f.cast(display,'u64'),t,f.c(0)])
    f.br(eq(f,status,f.c(0)),'allocate',f.p,'return',[status])
    a=f.block('allocate',types);owners=[]
    for i,size in enumerate([196744,528672,622848]):
        owner,ok=allocate(f,f.c(size));owners.append(owner)
        f.br(ok,'allocated'+str(i),a+owners,'fail'+str(i),owners)
        a=f.block('allocated'+str(i),types+['buffer']*(i+1));owners=a[len(types):];a=a[:len(types)]
    p,g,display,t,m=a;po,mo,wo=owners
    pw=loan(f,po,True);status=f.call('_pc_wct_packet',[p,f.cast(display,'u64'),pw,f.c(1)]);end(f,pw)
    f.br(eq(f,status,f.c(0)),'create',a+owners,'cleanup',owners+[status])
    a=f.block('create',types+['buffer']*3);p,g,display,t,m,po,mo,wo=a
    pr,mw,ww=loan(f,po),loan(f,mo,True),loan(f,wo,True)
    status=ccall(f,'create',[pr,mw,ww]);end(f,pr,mw,ww)
    f.br(eq(f,status,f.c(0)),'capacity',a,'cleanup',[po,mo,wo,status])
    a=f.block('capacity',types+['buffer']*3);p,g,display,t,m,po,mo,wo=a
    mr=loan(f,mo);used=rd(f,mr,8);end(f,mr)
    fits=f.both(f.cmp('ge',length(f,t),f.c(TRACKER_BYTES)),f.cmp('ge',length(f,m),used))
    f.br(fits,'publish',a+[used],'cleanup',[po,mo,wo,f.c(SMALL)])
    a=f.block('publish',types+['buffer']*3+['u64']);p,g,display,t,m,po,mo,wo,used=a
    pr,mr=loan(f,po),loan(f,mo);has=rd(f,pr,16)
    f.call('_pc_wct_initialize',[t,g,has]);cp(f,m,mr,used);end(f,pr,mr)
    f.j('cleanup',po,mo,wo,f.c(0))
    a=f.block('cleanup',['buffer']*3+['u64']);cleanup(f,a[:-1],a[-1])
    for i in range(3):
        owners=f.block('fail'+str(i),['buffer']*(i+1));cleanup(f,owners,f.c(ALLOC))
    result,=f.block('return',['u64']);f.ret(f.cast(result,'u32'))
    out.append(f.end())

def emit_simple(out):
    f=F('pc_word_completion_from_map',['readbuf','u64','u32','mutbuf'],'u32')
    m,g,h,t=f.p;status=ccall(f,'state_valid',[m])
    f.br(eq(f,status,f.c(0)),'flag',f.p,'return',[status])
    a=f.block('flag',['readbuf','u64','u32','mutbuf']);m,g,h,t=a
    f.br(f.cmp('le',h,f.c(1,'u32')),'capacity',a,'return',[f.c(ARGUMENT)])
    a=f.block('capacity',['readbuf','u64','u32','mutbuf']);m,g,h,t=a
    f.br(f.cmp('ge',length(f,t),f.c(TRACKER_BYTES)),'write',a,'return',[f.c(SMALL)])
    m,g,h,t=f.block('write',['readbuf','u64','u32','mutbuf'])
    f.ret(f.cast(f.call('_pc_wct_initialize',[t,g,f.cast(h,'u64')]),'u32'))
    result,=f.block('return',['u64']);f.ret(f.cast(result,'u32'));out.append(f.end())
    f=F('pc_word_completion_snapshot',['readbuf','readbuf','mutbuf'],'u32')
    t,m,o=f.p;status=f.call('_pc_wct_valid',[t,m])
    f.br(eq(f,status,f.c(0)),'measure',f.p,'return',[status])
    a=f.block('measure',['readbuf','readbuf','mutbuf']);t,m,o=a
    needed=f.call('_pc_wct_snapshot',[t,m,o,f.c(0)])
    f.br(f.cmp('le',needed,length(f,o)),'write',a,'return',[f.c(SMALL)])
    t,m,o=f.block('write',['readbuf','readbuf','mutbuf'])
    f.ret(f.cast(f.call('_pc_wct_snapshot',[t,m,o,f.c(1)]),'u32'))
    result,=f.block('return',['u64']);f.ret(f.cast(result,'u32'));out.append(f.end())
    f=F('pc_word_completion_belongs',['readbuf','readbuf','readbuf'],'u32')
    t,m,q=f.p;status=f.call('_pc_wct_valid',[t,m])
    f.br(eq(f,status,f.c(0)),'belongs',[m,q],'return',[status])
    m,q=f.block('belongs',['readbuf','readbuf']);f.ret(f.cast(ccall(f,'public_belongs',[m,q]),'u32'))
    result,=f.block('return',['u64']);f.ret(f.cast(result,'u32'));out.append(f.end())
    for reset in (True,False):
        types=['mutbuf','mutbuf']+(['u64'] if reset else [])
        f=F('pc_word_completion_'+('reset' if reset else 'clear'),types,'u32')
        t,m=f.p[:2];tr,mr=loan(f,t),loan(f,m);status=f.call('_pc_wct_valid',[tr,mr]);end(f,tr,mr)
        f.br(eq(f,status,f.c(0)),'admitted',f.p,'return',[status])
        a=f.block('admitted',types);t,m=a[:2]
        if reset:
            g=a[2];old=rd(f,t,16,True)
            f.br(f.cmp('gt',g,old),'write',a,'return',[f.c(STALE)])
            t,m,g=f.block('write',types);has=rd(f,t,24,True)
            ccall(f,'reset_impl',[m]);f.call('_pc_wct_initialize',[t,g,has])
        else:
            used=rd(f,m,8,True)
            f.op('buffer.fill_range',[t,f.c(0,'usize'),f.c(TRACKER_BYTES,'usize'),f.c(0,'u8')])
            f.op('buffer.fill_range',[m,f.c(0,'usize'),f.cast(used,'usize'),f.c(0,'u8')])
        f.ret(f.c(0,'u32'))
        result,=f.block('return',['u64']);f.ret(f.cast(result,'u32'));out.append(f.end())

def generate(hepta):
    _,Builder,compact,render=segment.locked_toolchain(hepta)
    from hepta.hia_agent_assembly import _parse_assembly_document
    base=segment.make_builder(Builder)
    class TrackerBuilder(base):
        def expr(self,e):
            if isinstance(e,ast.Name) and e.id in CONSTANTS:return self.c(CONSTANTS[e.id])
            return super().expr(e)
    foreign=[n for n in ast.parse((HERE/'segment_map_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    nodes=[n for n in ast.parse((HERE/'word_completion_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    names={n.name:'_pc_tsm_'+n.name for n in foreign};names.update({n:'_pc_tsm_'+n for n in segment.FOREIGN})
    names.update({n.name:'_pc_wct_'+n.name for n in nodes})
    signatures={n.name:([a.annotation.id for a in n.args.args],n.returns.id) for n in foreign+nodes}
    signatures.update(segment.FOREIGN)
    functions=[]
    for node in nodes:
        b=TrackerBuilder(node,names,signatures);b.statements(node.body)
        functions.append(dict(name=names[node.name],params=[b.param(p) for p in b.params],returns=[b.returns],
                              effects=['read','write','trap'],entry='b0',blocks=b.blocks))
    extras=[];emit_event(extras);emit_new(extras);emit_simple(extras)
    functions.extend(_parse_assembly_document('hia-asm.v1 hepta.hia.program.v8 word_completion_extra\n'+''.join(extras))['functions'])
    own={f['name'] for f in functions}
    dependencies=['protocol/utf8','text/markup','text/alnum','text/segment_map']
    previous=[]
    for name in dependencies:previous.extend(_parse_assembly_document((ROOT/'hia'/f'{name}.hia').read_text())['functions'])
    document=compact(dict(schema='hepta.hia.program.v8',module='pipecat_word_completion',functions=previous+functions))
    text=render(document);output=[text.splitlines()[0]];keep=False
    for line in text.splitlines()[1:]:
        if line.startswith('fn '):keep=line[3:line.index('(')] in own
        if keep:output.append(line)
    exact_lines=len(output)+sum(len((ROOT/'hia'/f'{n}.hia').read_text().splitlines())-1 for n in dependencies)
    count=len(document['functions'])
    if count>128 or exact_lines>16384:raise ValueError(f'unchanged native profile exceeded: {count} functions / {exact_lines} lines')
    abi=dict(schema='pipecat.hia.abi.v1',dependencies=['text/segment_map'],
             borrowed_exports=[dict(name=name,max_extent=1048576) for name in PUBLIC])
    return '\n'.join(output)+'\n',json.dumps(abi,indent=2)+'\n',dict(module_functions=len(own),
        closure_functions=count,closure_lines=exact_lines,compacted_closure_lines=len(text.splitlines()),
        max_block_parameters=max(len(b['params']) for f in document['functions'] for b in f['blocks']))

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--hepta',default=os.environ.get('PIPECAT_HEPTA_ROOT'));p.add_argument('--check',action='store_true');a=p.parse_args()
    if not a.hepta:p.error('--hepta or PIPECAT_HEPTA_ROOT required')
    source,abi,budget=generate(a.hepta)
    for path,value in [(HERE/'word_completion.hia',source),(HERE/'word_completion.abi.json',abi)]:
        if a.check:
            if path.read_text()!=value:raise ValueError('generated source differs: '+str(path))
        else:path.write_text(value)
    print(json.dumps(dict(status='PASS',**budget)),flush=True)
if __name__=='__main__':main()
