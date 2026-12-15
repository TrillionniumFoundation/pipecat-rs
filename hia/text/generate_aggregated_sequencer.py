#!/usr/bin/env python3
"""Author complete public aggregate sequencing as bounded native HIA."""
from __future__ import annotations
import argparse,ast,json,os,sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(HERE))
import generate_segment_map as segment
import aggregated_sequencer_layout as layout
import aggregated_sequencer_composition as composition
from generate_word_completion import F,allocate,loan,end,rd,length,eq
from generate_json_number_format import clear
DEPENDENCIES=['protocol/utf8','text/markup','text/alnum','text/segment_map',
              'text/word_completion','text/word_completion_bank','text/tts_frame_identity']

def call(f,name,args):return f.call('_ags_'+name,args)
def finish(f,owners,status):
    for owner in reversed(owners):clear(f,owner)
    f.ret(f.cast(status,'u32'))

def adapters(out):
    types=['readbuf','readbuf','mutbuf','mutbuf']
    f=F('_ags_tracker_new',types,alloc=True);s,r,t,m=f.p
    n=f.add(f.c(136),f.add(rd(f,r,88),f.add(rd(f,r,104),rd(f,r,120))))
    owner,ok=allocate(f,n)
    f.br(ok,'write',f.p+[owner],'failure',[owner])
    s,r,t,m,owner=f.block('write',types+['buffer'])
    v=loan(f,owner,True);call(f,'tracker_packet',[s,r,v]);end(f,v)
    v=loan(f,owner);rc=f.call('pc_word_completion_new',[v,rd(f,s,32),f.c(1,'u32'),t,m],'u32');end(f,v)
    clear(f,owner);f.ret(f.cast(rc,'u64'))
    owner,=f.block('failure',['buffer']);clear(f,owner);f.ret(f.c(0x8000001a));out.append(f.end())
    types=['mutbuf','mutbuf','readbuf','u64','u64']
    f=F('_ags_tracker_word',types,alloc=True);t,m,q,g,op=f.p
    n=f.sel(eq(f,op,f.c(0)),rd(f,q,0),f.c(0));word,ok=allocate(f,n)
    f.br(ok,'allocate',f.p+[word,n],'failure1',[word])
    a=f.block('allocate',types+['buffer','u64']);snapshot,ok=allocate(f,f.c(332032))
    f.br(ok,'copy',a+[snapshot],'failure2',[a[-2],snapshot])
    t,m,q,g,op,word,n,snapshot=f.block('copy',types+['buffer','u64','buffer'])
    v=loan(f,word,True);f.op('buffer.copy_range',[v,q,f.c(0,'usize'),f.c(64,'usize'),f.cast(n,'usize')]);end(f,v)
    f.br(eq(f,op,f.c(0)),'add',[t,m,g,word,snapshot],'complete',[t,m,g,word,snapshot])
    for label in ('add','complete'):
        t,m,g,word,snapshot=f.block(label,['mutbuf','mutbuf','u64','buffer','buffer'])
        wr,sw=loan(f,word),loan(f,snapshot,True)
        args=[t,m,g]+([f.c(0,'u32')] if label=='complete' else [])+[wr,sw]
        rc=f.call('pc_word_completion_'+label,args,'u32');end(f,wr,sw)
        status=f.sel(f.cmp('lt',rc,f.c(0x80000000,'u32')),f.c(0),f.cast(rc,'u64'))
        clear(f,snapshot);clear(f,word);f.ret(status)
    owners=f.block('failure2',['buffer','buffer'])
    for owner in reversed(owners):clear(f,owner)
    f.ret(f.c(0x8000001a))
    owner,=f.block('failure1',['buffer']);clear(f,owner);f.ret(f.c(0x8000001a));out.append(f.end())

def validation(out):
    types=['readbuf']*3;f=F('_ags_valid',types,alloc=True);a=f.p
    for index,(name,args,public,error) in enumerate([
        ('_ags_structure',[a[0]],False,None),('_pc_wcb_structure',[a[1]],False,layout.ERRORS['STATE']),
        ('pc_tts_frame_identity_validate',[a[2]],True,layout.ERRORS['IDENTITY'])]):
        # Rebuild argument selection after each generated block.
        args=[a[index]];rc=f.call(name,args,'u32' if public else 'u64')
        rc=f.cast(rc,'u64') if public else rc
        value=rc if error is None else f.c(error)
        f.br(eq(f,rc,f.c(0)),'check'+str(index),a,'return',[value]);a=f.block('check'+str(index),types)
    empty=eq(f,rd(f,a[1],16),f.c(0));to,ok=allocate(f,f.sel(empty,f.c(0),f.c(layout.TRACKER_BYTES)))
    f.br(ok,'allocate',a+[to,empty],'failure1',[to])
    s,b,i,to,empty=f.block('allocate',types+['buffer','bool']);mo,ok=allocate(f,f.sel(empty,f.c(0),f.c(layout.MAP_BYTES)))
    f.br(ok,'cross',[s,b,i,to,mo],'failure2',[to,mo])
    s,b,i,to,mo=f.block('cross',types+['buffer','buffer']);tw,mw=loan(f,to,True),loan(f,mo,True)
    rc=call(f,'cross',[s,b,i,tw,mw]);end(f,tw,mw);clear(f,mo);clear(f,to);f.ret(rc)
    owners=f.block('failure2',['buffer','buffer'])
    for owner in reversed(owners):clear(f,owner)
    f.ret(f.c(layout.ERRORS['ALLOC']))
    owner,=f.block('failure1',['buffer']);clear(f,owner);f.ret(f.c(layout.ERRORS['ALLOC']))
    rc,=f.block('return',['u64']);f.ret(rc);out.append(f.end())
    f=F('pc_aggregated_sequencer_snapshot',['readbuf']*3+['mutbuf'],'u32',alloc=True)
    rc=call(f,'valid',f.p[:3]);f.br(eq(f,rc,f.c(0)),'write',f.p,'return',[rc])
    s,b,i,o=f.block('write',['readbuf']*3+['mutbuf']);f.ret(f.cast(call(f,'snapshot',[s,b,o]),'u32'))
    rc,=f.block('return',['u64']);f.ret(f.cast(rc,'u32'));out.append(f.end())
    f=F('pc_aggregated_sequencer_clear',['mutbuf','mutbuf'],'u32',alloc=True)
    s,b=f.p;sr,br=loan(f,s),loan(f,b);sc=call(f,'structure',[sr]);bc=f.call('_pc_wcb_structure',[br]);end(f,sr,br)
    f.br(f.both(eq(f,sc,f.c(0)),eq(f,bc,f.c(0))),'erase',f.p,'return',[])
    s,b=f.block('erase',['mutbuf','mutbuf'])
    for view in (s,b):f.op('buffer.fill_range',[view,f.c(0,'usize'),f.cast(rd(f,view,8,True),'usize'),f.c(0,'u8')])
    f.ret(f.c(0,'u32'));f.block('return');f.ret(f.c(layout.ERRORS['STATE'],'u32'));out.append(f.end())

def constructor(out):
    types=['readbuf','mutbuf','mutbuf','mutbuf'];f=F('pc_aggregated_sequencer_new',types,'u32',alloc=True);a=f.p
    rc=call(f,'packet',[a[0],f.c(1)]);f.br(eq(f,rc,f.c(0)),'config',a,'return',[rc]);a=f.block('config',types)
    rc=call(f,'configuration',[a[0]]);f.br(eq(f,rc,f.c(0)),'identity',a,'return',[rc]);a=f.block('identity',types)
    ir=loan(f,a[1]);rc=f.call('pc_tts_frame_identity_validate',[ir],'u32');end(f,ir)
    f.br(eq(f,rc,f.c(0,'u32')),'allocate',a,'return',[f.c(layout.ERRORS['IDENTITY'])]);a=f.block('allocate',types)
    io,ok=allocate(f,f.c(80));f.br(ok,'state',a+[io],'failure1',[io])
    a=f.block('state',types+['buffer']);so,ok=allocate(f,f.c(layout.STATE_HEADER));f.br(ok,'issue',a+[so],'failure2',[a[-1],so])
    r,i,s,b,io,so=f.block('issue',types+['buffer','buffer'])
    ir,iw,sw=loan(f,i),loan(f,io,True),loan(f,so,True)
    f.op('buffer.copy_range',[iw,ir,f.c(0,'usize'),f.c(0,'usize'),f.c(80,'usize')]);end(f,ir)
    rc=f.call('pc_tts_frame_identity_issue_context',[iw,sw],'u32');end(f,iw,sw)
    f.br(eq(f,rc,f.c(0,'u32')),'initialize',[r,i,s,b,io,so],'cleanup',[io,so,f.c(layout.ERRORS['IDENTITY_EXHAUSTED'])])
    r,i,s,b,io,so=f.block('initialize',types+['buffer','buffer'])
    sw=loan(f,so,True);owner=rd(f,sw,0,True);call(f,'initialize',[r,sw,owner]);end(f,sw)
    fits=f.both(f.cmp('ge',length(f,s),f.c(layout.STATE_HEADER)),f.cmp('ge',length(f,b),f.c(32)))
    f.br(fits,'publish',[r,i,s,b,io,so],'cleanup',[io,so,f.c(layout.ERRORS['SMALL'])])
    r,i,s,b,io,so=f.block('publish',types+['buffer','buffer'])
    for dest,owner,n in [(s,so,layout.STATE_HEADER),(i,io,80)]:
        view=loan(f,owner);f.op('buffer.copy_range',[dest,view,f.c(0,'usize'),f.c(0,'usize'),f.c(n,'usize')]);end(f,view)
    f.call('_pc_wcb_initialize',[b]);f.j('cleanup',io,so,f.c(0))
    io,so,rc=f.block('cleanup',['buffer','buffer','u64']);finish(f,[io,so],rc)
    owners=f.block('failure2',['buffer','buffer']);finish(f,owners,f.c(layout.ERRORS['ALLOC']))
    owner,=f.block('failure1',['buffer']);finish(f,[owner],f.c(layout.ERRORS['ALLOC']))
    rc,=f.block('return',['u64']);f.ret(f.cast(rc,'u32'));out.append(f.end())

def step(out):
    types=['mutbuf','mutbuf','readbuf','readbuf','mutbuf','mutbuf','mutbuf']
    f=F('pc_aggregated_sequencer_step',types,'u32',alloc=True);a=f.p
    rc=call(f,'packet',[a[3],f.c(0)]);f.br(eq(f,rc,f.c(0)),'valid',a,'return',[rc]);a=f.block('valid',types)
    sr,br=loan(f,a[0]),loan(f,a[1]);rc=call(f,'valid',[sr,br,a[2]]);end(f,sr,br)
    f.br(eq(f,rc,f.c(0)),'allocate',a,'return',[rc]);a=f.block('allocate',types)
    owners=[];sizes=[1048576,1048576,layout.TRACKER_BYTES,layout.MAP_BYTES,layout.WORK_BYTES,1048576,1048576]
    for index,n in enumerate(sizes):
        owner,ok=allocate(f,f.c(n));owners.append(owner)
        f.br(ok,'allocated'+str(index),a+owners,'failure'+str(index),owners)
        args=f.block('allocated'+str(index),types+['buffer']*(index+1));a,owners=args[:7],args[7:]
    for index in range(2):
        src,dest=loan(f,a[index]),loan(f,owners[index],True)
        f.op('buffer.copy_range',[dest,src,f.c(0,'usize'),f.c(0,'usize'),f.cast(rd(f,src,8),'usize')]);end(f,src,dest)
    e=loan(f,owners[5],True);call(f,'events_init',[e]);end(f,e)
    views=[loan(f,owner,True) for owner in owners];rc=call(f,'run',views+[a[3]]);end(f,*views)
    semantic=f.both(f.cmp('ge',rc,f.c(0x80001b10)),f.cmp('le',rc,f.c(0x80001b1e)))
    f.br(f.either(eq(f,rc,f.c(0)),semantic),'capacity',a+owners+[rc],'cleanup',owners+[rc])
    full=types+['buffer']*7
    args=f.block('capacity',full+['u64']);a,owners,rc=args[:7],args[7:-1],args[-1]
    sv,bv=loan(f,owners[0]),loan(f,owners[1]);sn,bn=rd(f,sv,8),rd(f,bv,8);end(f,sv,bv)
    fits=f.cmp('le',f.add(f.c(80),f.add(sn,bn)),f.c(1048576))
    f.br(fits,'state_capacity',args+[sn,bn],'cleanup',owners+[f.c(layout.ERRORS['PROFILE'])])
    args=f.block('state_capacity',full+['u64']*3);a,owners,rc,sn,bn=args[:7],args[7:14],*args[14:]
    fits=f.both(f.cmp('ge',length(f,a[0]),sn),f.cmp('ge',length(f,a[1]),bn))
    f.br(fits,'mode',a+owners+[rc],'cleanup',owners+[f.c(layout.ERRORS['SMALL'])])
    args=f.block('mode',full+['u64']);a,owners,rc=args[:7],args[7:-1],args[-1]
    f.br(eq(f,rc,f.c(0)),'outputs',a+owners,'publish_states',args)
    args=f.block('outputs',full);a,owners=args[:7],args[7:]
    e=loan(f,owners[5]);en,pn=rd(f,e,8),rd(f,e,32);end(f,e)
    fits=f.both(f.cmp('ge',length(f,a[4]),en),f.both(f.cmp('ge',length(f,a[5]),pn),f.cmp('ge',length(f,a[6]),f.c(layout.RESULT_BYTES))))
    f.br(fits,'publish_states',a+owners+[f.c(0)],'cleanup',owners+[f.c(layout.ERRORS['SMALL'])])
    args=f.block('publish_states',full+['u64']);a,owners,rc=args[:7],args[7:-1],args[-1]
    for index in range(2):
        caller,private=loan(f,a[index]),loan(f,owners[index]);old,new=rd(f,caller,8),rd(f,private,8);end(f,caller)
        n=f.sel(f.cmp('gt',old,new),old,new)
        f.op('buffer.copy_range',[a[index],private,f.c(0,'usize'),f.c(0,'usize'),f.cast(n,'usize')]);end(f,private)
    f.br(eq(f,rc,f.c(0)),'publish_outputs',a+owners,'cleanup',owners+[rc])
    args=f.block('publish_outputs',full);a,owners=args[:7],args[7:]
    e,p,q=loan(f,owners[5]),loan(f,owners[6]),loan(f,owners[4])
    for dest,src,n in [(a[4],e,rd(f,e,8)),(a[5],p,rd(f,e,32))]:
        f.op('buffer.copy_range',[dest,src,f.c(0,'usize'),f.c(0,'usize'),f.cast(n,'usize')])
    call(f,'result',[a[3],q,a[6]]);end(f,e,p,q);f.j('cleanup',*owners,f.c(0))
    args=f.block('cleanup',['buffer']*7+['u64']);finish(f,args[:-1],args[-1])
    for index in range(7):
        owners=f.block('failure'+str(index),['buffer']*(index+1));finish(f,owners,f.c(layout.ERRORS['ALLOC']))
    rc,=f.block('return',['u64']);f.ret(f.cast(rc,'u32'));out.append(f.end())

def authored(hepta):
    _,Builder,compact,render=segment.locked_toolchain(hepta)
    from hepta.hia_agent_assembly import _parse_assembly_document,_render_assembly_document
    base=segment.make_builder(Builder)
    class NativeBuilder(base):
        def expr(self,e):
            if isinstance(e,ast.Name) and e.id in layout.CONSTANTS:return self.c(layout.CONSTANTS[e.id])
            if isinstance(e,ast.Call) and isinstance(e.func,ast.Name):
                name=e.func.id
                if name in ('copy_bytes','move_within'):
                    args=[self.expr(x) for x in e.args]
                    if name=='move_within' or args[0]==args[1]:
                        rest=args[1:] if name=='move_within' else args[2:]
                        return self.op('buffer.move_within',[args[0]]+[self.cast(x,'usize') for x in rest])
                    borrowed=None
                    if args[1][1]=='mutbuf':borrowed=self.op('borrow.read',[args[1]],'readbuf');args[1]=borrowed
                    result=self.op('buffer.copy_range',args[:2]+[self.cast(x,'usize') for x in args[2:]])
                    if borrowed is not None:self.op('loan.end',[borrowed])
                    return result
                if name in self.signatures:
                    args=[self.expr(x) for x in e.args];sig=self.signatures[name]
                    if len(args)!=len(sig[0]):raise ValueError('callee arity changed: '+name)
                    values=[];borrows=[]
                    for value,typ in zip(args,sig[0],strict=True):
                        if value[1]=='mutbuf' and typ=='readbuf':value=self.op('borrow.read',[value],'readbuf');borrows.append(value)
                        elif value[1]!=typ:value=self.cast(value,typ)
                        values.append(value)
                    result=self.op('call',values,sig[1],function=self.names[name])
                    for value in reversed(borrows):self.op('loan.end',[value])
                    return result
            return super().expr(e)
    original=[n for n in ast.parse((HERE/'segment_map_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    banks=[n for n in ast.parse((HERE/'word_completion_bank_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    nodes=[n for n in ast.parse((HERE/'aggregated_sequencer_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    names={n.name:'_pc_tsm_'+n.name for n in original};signatures={n.name:([a.annotation.id for a in n.args.args],n.returns.id) for n in original}
    names.update({n:'_pc_tsm_'+n for n in segment.FOREIGN});signatures.update(segment.FOREIGN)
    for alias,original_name in [('map_complete','complete'),('map_belongs','belongs')]:names[alias]=names[original_name];signatures[alias]=signatures[original_name]
    for alias,original_name in [('bank_locate','locate'),('bank_init','initialize'),('bank_unpack','unpack_record'),('bank_put','put_record'),('bank_remove','remove_record')]:
        node=next(n for n in banks if n.name==original_name);names[alias]='_pc_wcb_'+original_name
        signatures[alias]=([a.annotation.id for a in node.args.args],node.returns.id)
    names['bank_restore_valid']='_pc_wcb_restore_valid';signatures['bank_restore_valid']=(['readbuf','u64','mutbuf','mutbuf'],'u64')
    for name,types in [('tracker_new',['readbuf','readbuf','mutbuf','mutbuf']),('tracker_word',['mutbuf','mutbuf','readbuf','u64','u64'])]:
        names[name]='_ags_'+name;signatures[name]=(types,'u64')
    for node in nodes:names[node.name]='_ags_'+node.name;signatures[node.name]=([a.annotation.id for a in node.args.args],node.returns.id)
    functions=[]
    for node in nodes:
        b=NativeBuilder(node,names,signatures);b.statements(node.body)
        functions.append(dict(name=names[node.name],params=[b.param(x) for x in b.params],returns=[b.returns],
            effects=['alloc','read','write','trap'],entry='b0',blocks=b.blocks))
    extra=[];adapters(extra);validation(extra);constructor(extra);step(extra)
    functions.extend(_parse_assembly_document('hia-asm.v1 hepta.hia.program.v8 sequencer_adapters\n'+''.join(extra))['functions'])
    own={f['name'] for f in functions};previous=[]
    for dep in DEPENDENCIES:previous.extend(_parse_assembly_document((ROOT/'hia'/f'{dep}.hia').read_text())['functions'])
    inventory={f['name']:f for f in previous+functions}
    if len(inventory)!=len(previous)+len(functions):raise ValueError('duplicate author function')
    selected=set()
    def reach(name):
        if name in selected:return
        if name not in inventory:raise ValueError('missing author callee: '+name)
        selected.add(name)
        for block in inventory[name]['blocks']:
            for op in block['ops']:
                if op['op']=='call':reach(op['attrs']['function'])
    for name in own:reach(name)
    document=compact(dict(schema='hepta.hia.program.v8',module='pipecat_aggregated_sequencer',
        functions=[f for f in previous+functions if f['name'] in selected]))
    document=dict(document,functions=[f for f in document['functions'] if f['name'] in own])
    source=_render_assembly_document(document)
    if _parse_assembly_document(source)!=document:raise ValueError('author assembly round trip changed Core')
    if len(source.encode())>1048576 or len(source.splitlines())>16384:raise ValueError('author unit exceeds unchanged parser limits')
    return source,document

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--hepta',default=os.environ.get('PIPECAT_HEPTA_ROOT'));p.add_argument('--check',action='store_true');a=p.parse_args()
    if not a.hepta:p.error('--hepta or PIPECAT_HEPTA_ROOT required')
    source,document=authored(a.hepta)
    def save(path,raw):
        if a.check:
            if path.read_bytes()!=raw:raise ValueError('generated source differs: '+str(path))
        else:
            temp=path.with_name(path.name+'.writing')
            with temp.open('wb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
            os.replace(temp,path)
    save(HERE/'aggregated_sequencer.hia',source.encode());save(HERE/'aggregated_sequencer.abi.json',composition.wire(composition.abi()))
    save(HERE/'aggregated_sequencer.inputs.json',composition.wire(composition.plan()[0]))
    print(json.dumps(dict(status='AUTHORING_ONLY',functions=len(document['functions']),lines=len(source.splitlines()),bytes=len(source.encode()),
        max_block_parameters=max(len(b['params']) for f in document['functions'] for b in f['blocks']))),flush=True)
if __name__=='__main__':main()
