#!/usr/bin/env python3
"""Author the bounded native complete-aggregate TTS lifecycle."""
from __future__ import annotations
import argparse,ast,hashlib,json,os,sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(HERE))
import generate_segment_map as segment
import tts_alignment_aggregate_layout as layout
import tts_alignment_frames_layout as frames
import tts_alignment_aggregate_composition as composition
from generate_word_completion import F,allocate,loan,end,rd,length,eq
from generate_json_number_format import clear

CONSTANTS=dict(layout.CONSTANTS,EVENT_HEADER=frames.EVENT_HEADER_BYTES,
              EVENT_ROW=frames.EVENT_ROW_BYTES,EVENT_MAGIC=frames.EVENT_MAGIC)
DEPENDENCIES=['protocol/utf8','text/markup','text/alnum','text/segment_map',
              'text/word_completion','text/word_completion_bank','numeric/float64_ops',
              'text/tts_frame_identity','text/tts_alignment_frames']
PUBLIC=['pc_tts_alignment_aggregate_'+x for x in ['new','step','snapshot','clear']]

def call(f,name,args):return f.call('_tta_'+name,args)
def finish_owners(f,owners,result):
    for owner in reversed(owners):clear(f,owner)
    f.ret(result)

def tracker_adapters(out):
    f=F('_tta_tracker_new',['readbuf','readbuf','mutbuf','mutbuf'],alloc=True)
    s,r,t,m=f.p
    n=f.add(f.c(136),f.add(rd(f,r,40),f.add(rd(f,r,56),rd(f,r,72))))
    owner,ok=allocate(f,n)
    f.br(ok,'build',f.p+[owner],'failure',[owner])
    s,r,t,m,owner=f.block('build',['readbuf','readbuf','mutbuf','mutbuf','buffer'])
    w=loan(f,owner,True);call(f,'tracker_packet',[s,r,w]);end(f,w)
    pr=loan(f,owner)
    result=f.call('pc_word_completion_new',[pr,rd(f,s,layout.STATE_FIELDS['GENERATION']),f.c(1,'u32'),t,m],'u32')
    end(f,pr);finish_owners(f,[owner],f.cast(result,'u64'))
    owner,=f.block('failure',['buffer']);finish_owners(f,[owner],f.c(0x8000001a))
    out.append(f.end())
    types=['mutbuf','mutbuf','readbuf','u64','u64']
    f=F('_tta_tracker_word',types,alloc=True)
    t,m,q,g,op=f.p
    n=f.sel(eq(f,op,f.c(0)),rd(f,q,0),f.c(0))
    word,ok=allocate(f,n)
    f.br(ok,'allocate',f.p+[word,n],'failure1',[word])
    a=f.block('allocate',types+['buffer','u64']);snapshot,sok=allocate(f,f.c(332032))
    f.br(sok,'copy',a+[snapshot],'failure2',[a[-2],snapshot])
    t,m,q,g,op,word,n,snapshot=f.block('copy',types+['buffer','u64','buffer'])
    w=loan(f,word,True)
    f.op('buffer.copy_range',[w,q,f.c(0,'usize'),f.c(32,'usize'),f.cast(n,'usize')]);end(f,w)
    f.br(eq(f,op,f.c(0)),'add',[t,m,g,word,snapshot],'complete',[t,m,g,word,snapshot])
    for label in ('add','complete'):
        t,m,g,word,snapshot=f.block(label,['mutbuf','mutbuf','u64','buffer','buffer'])
        wr,sw=loan(f,word),loan(f,snapshot,True)
        args=[t,m,g]+([f.c(0,'u32')] if label=='complete' else [])+[wr,sw]
        result=f.call('pc_word_completion_'+label,args,'u32');end(f,wr,sw)
        status=f.sel(f.cmp('lt',result,f.c(0x80000000,'u32')),f.c(0),f.cast(result,'u64'))
        finish_owners(f,[word,snapshot],status)
    owners=f.block('failure2',['buffer','buffer']);finish_owners(f,owners,f.c(0x8000001a))
    owner,=f.block('failure1',['buffer']);finish_owners(f,[owner],f.c(0x8000001a))
    out.append(f.end())

def emit_validation(out):
    types=['readbuf']*4
    f=F('_tta_valid',types,alloc=True);a=f.p
    checks=[('metadata_valid',[0],False),('pc_word_completion_bank_validate',[1],True),
            ('records_valid',[0,1],False),('pc_tts_frame_identity_validate',[3],True),
            ('pc_tts_alignment_frames_validate',[2,3],True),('cross',[0,1,2,3],False)]
    for index,(name,indices,public) in enumerate(checks):
        args=[a[i] for i in indices]
        if public:
            result=f.cast(f.call(name,args,'u32'),'u64')
            result=call(f,'errors' if index==1 else 'frame_error',[result])
        else:result=call(f,name,args)
        f.br(eq(f,result,f.c(0)),'check'+str(index),a,'return',[result])
        a=f.block('check'+str(index),types)
    f.ret(f.c(0));result,=f.block('return',['u64']);f.ret(result);out.append(f.end())
    f=F('pc_tts_alignment_aggregate_snapshot',['readbuf']*4+['mutbuf'],'u32',alloc=True)
    status=call(f,'valid',f.p[:4])
    f.br(eq(f,status,f.c(0)),'write',f.p,'return',[status])
    s,b,m,i,o=f.block('write',['readbuf']*4+['mutbuf'])
    f.ret(f.cast(call(f,'snapshot',[s,o,rd(f,b,8)]),'u32'))
    status,=f.block('return',['u64']);f.ret(f.cast(status,'u32'));out.append(f.end())
    f=F('pc_tts_alignment_aggregate_clear',['mutbuf']*3+['readbuf'],'u32',alloc=True)
    views=[loan(f,x) for x in f.p[:3]]
    status=call(f,'valid',views+[f.p[3]]);end(f,*views)
    f.br(eq(f,status,f.c(0)),'erase',f.p[:3],'return',[status])
    s,b,m=f.block('erase',['mutbuf']*3)
    for value in (s,b,m):
        n=rd(f,value,8,True)
        f.op('buffer.fill_range',[value,f.c(0,'usize'),f.cast(n,'usize'),f.c(0,'u8')])
    f.ret(f.c(0,'u32'));status,=f.block('return',['u64']);f.ret(f.cast(status,'u32'));out.append(f.end())

def frame_new_adapter(out):
    types=['readbuf','readbuf','u64','mutbuf'];f=F('_tta_frame_new',types,alloc=True)
    r,i,owner,m=f.p;buf,ok=allocate(f,rd(f,r,72))
    f.br(ok,'create',f.p+[buf],'failure',[buf])
    r,i,owner,m,buf=f.block('create',types+['buffer']);w=loan(f,buf,True)
    f.op('buffer.copy_range',[w,r,f.c(0,'usize'),f.cast(rd(f,r,64),'usize'),f.cast(rd(f,r,72),'usize')]);end(f,w)
    v=loan(f,buf)
    result=f.call('pc_tts_alignment_frames_new',[i,owner,rd(f,r,32),f.c(0),
        f.cast(rd(f,r,40),'u32'),rd(f,r,56),v,m],'u32')
    end(f,v);finish_owners(f,[buf],call(f,'frame_error',[f.cast(result,'u64')]))
    buf,=f.block('failure',['buffer']);finish_owners(f,[buf],f.c(layout.ERRORS['ALLOC']));out.append(f.end())

def emit_new(out):
    types=['readbuf','mutbuf','mutbuf','mutbuf','mutbuf']
    f=F('pc_tts_alignment_aggregate_new',types,'u32',alloc=True);a=f.p
    rc=call(f,'packet',[a[0],f.c(1)])
    f.br(eq(f,rc,f.c(0)),'config',a,'return',[rc]);a=f.block('config',types)
    rc=call(f,'configuration',[a[0]])
    f.br(eq(f,rc,f.c(0)),'identity',a,'return',[rc]);a=f.block('identity',types)
    ir=loan(f,a[1]);rc=f.call('pc_tts_frame_identity_validate',[ir],'u32');end(f,ir)
    f.br(eq(f,rc,f.c(0,'u32')),'allocate',a,'return',[f.c(layout.ERRORS['IDENTITY'])])
    a=f.block('allocate',types);owners=[]
    for index,size in enumerate([80,1048576,32,1048576]):
        owner,ok=allocate(f,f.c(size));owners.append(owner)
        f.br(ok,'allocated'+str(index),a+owners,'failed'+str(index),owners)
        args=f.block('allocated'+str(index),types+['buffer']*(index+1));a,owners=args[:5],args[5:]
    r,ident,s,b,m=a;io,so,bo,mo=owners
    ir,iw=loan(f,ident),loan(f,io,True)
    f.op('buffer.copy_range',[iw,ir,f.c(0,'usize'),f.c(0,'usize'),f.c(80,'usize')]);end(f,ir)
    sw=loan(f,so,True);rc=f.call('pc_tts_frame_identity_issue_context',[iw,sw],'u32');end(f,iw,sw)
    f.br(eq(f,rc,f.c(0,'u32')),'tail',a+owners,'cleanup',owners+[f.c(layout.ERRORS['IDENTITY_EXHAUSTED'])])
    args=f.block('tail',types+['buffer']*4);a,owners=args[:5],args[5:]
    rc=call(f,'configuration_tail',[a[0]])
    f.br(eq(f,rc,f.c(0)),'initialize',args,'semantic',[a[1]]+owners+[rc])
    args=f.block('initialize',types+['buffer']*4);r,ident,s,b,m,io,so,bo,mo=args
    sr=loan(f,so);issued=rd(f,sr,0);end(f,sr)
    sw,bw=loan(f,so,True),loan(f,bo,True)
    call(f,'initialize',[r,sw,issued]);f.call('_pc_wcb_initialize',[bw]);end(f,sw,bw)
    ir,mw=loan(f,io),loan(f,mo,True);rc=call(f,'frame_new',[r,ir,issued,mw]);end(f,ir,mw)
    f.br(eq(f,rc,f.c(0)),'capacity',args,'classify',[ident,io,so,bo,mo,rc])
    ident,io,so,bo,mo,rc=f.block('classify',['mutbuf']+['buffer']*4+['u64'])
    f.br(f.cmp('ge',rc,f.c(0x80001911)),'semantic',[ident,io,so,bo,mo,rc],'cleanup',[io,so,bo,mo,rc])
    args=f.block('capacity',types+['buffer']*4);r,ident,s,b,m,io,so,bo,mo=args
    sr,mr=loan(f,so),loan(f,mo);sn,mn=rd(f,sr,8),rd(f,mr,8);end(f,sr,mr)
    fits=f.both(f.cmp('ge',length(f,s),sn),f.both(f.cmp('ge',length(f,b),f.c(32)),f.cmp('ge',length(f,m),mn)))
    f.br(fits,'publish',args+[sn,mn],'cleanup',[io,so,bo,mo,f.c(layout.ERRORS['SMALL'])])
    args=f.block('publish',types+['buffer']*4+['u64']*2);r,ident,s,b,m,io,so,bo,mo,sn,mn=args
    for dest,owner,n in [(s,so,sn),(b,bo,f.c(32)),(m,mo,mn),(ident,io,f.c(80))]:
        view=loan(f,owner)
        f.op('buffer.copy_range',[dest,view,f.c(0,'usize'),f.c(0,'usize'),f.cast(n,'usize')]);end(f,view)
    f.j('cleanup',io,so,bo,mo,f.c(0))
    ident,io,so,bo,mo,rc=f.block('semantic',['mutbuf']+['buffer']*4+['u64'])
    ir=loan(f,io);f.op('buffer.copy_range',[ident,ir,f.c(0,'usize'),f.c(0,'usize'),f.c(80,'usize')]);end(f,ir)
    f.j('cleanup',io,so,bo,mo,rc)
    args=f.block('cleanup',['buffer']*4+['u64'])
    for owner in reversed(args[:-1]):clear(f,owner)
    f.ret(f.cast(args[-1],'u32'))
    for index in range(4):
        owners=f.block('failed'+str(index),['buffer']*(index+1))
        for owner in reversed(owners):clear(f,owner)
        f.ret(f.c(layout.ERRORS['ALLOC'],'u32'))
    rc,=f.block('return',['u64']);f.ret(f.cast(rc,'u32'));out.append(f.end())

def emit_step(out):
    types=['mutbuf']*4+['readbuf']+['mutbuf']*3
    f=F('pc_tts_alignment_aggregate_step',types,'u32',alloc=True);a=f.p
    rc=call(f,'packet',[a[4],f.c(0)])
    f.br(eq(f,rc,f.c(0)),'valid',a,'return',[rc]);a=f.block('valid',types)
    views=[loan(f,x) for x in a[:4]];rc=call(f,'valid',views);end(f,*views)
    f.br(eq(f,rc,f.c(0)),'allocate',a,'return',[rc]);a=f.block('allocate',types)
    owners=[];sizes=[1048576,1048576,1048576,80,135424,528672,4128,1048576,1048576,1048576,1048576]
    for index,size in enumerate(sizes):
        owner,ok=allocate(f,f.c(size));owners.append(owner)
        f.br(ok,'allocated'+str(index),a+owners,'failed'+str(index),owners)
        args=f.block('allocated'+str(index),types+['buffer']*(index+1));a,owners=args[:8],args[8:]
    for index in range(4):
        src,dest=loan(f,a[index]),loan(f,owners[index],True)
        n=f.c(80) if index==3 else rd(f,src,8)
        f.op('buffer.copy_range',[dest,src,f.c(0,'usize'),f.c(0,'usize'),f.cast(n,'usize')]);end(f,src,dest)
    e=loan(f,owners[7],True);call(f,'events_init',[e]);end(f,e)
    stages=[loan(f,owners[index],True) for index in [0,1,4,5,6,7,8]]
    rc=call(f,'run',stages+[a[4]]);end(f,*stages)
    f.br(eq(f,rc,f.c(0)),'convert',a+owners,'alignment_error',a+owners+[rc])
    emit_step_tail(f,types,len(owners))
    for index in range(len(sizes)):
        allocated=f.block('failed'+str(index),['buffer']*(index+1))
        for owner in reversed(allocated):clear(f,owner)
        f.ret(f.c(layout.ERRORS['ALLOC'],'u32'))
    rc,=f.block('return',['u64']);f.ret(f.cast(rc,'u32'));out.append(f.end())

def emit_step_tail(f,types,count):
    full=types+['buffer']*count
    args=f.block('alignment_error',full+['u64']);a,owners,rc=args[:8],args[8:-1],args[-1]
    semantic=f.both(f.cmp('ge',rc,f.c(0x80001610)),f.cmp('le',rc,f.c(0x8000162a)))
    original_apply=f.both(f.cmp('le',rd(f,a[4],16),f.c(6)),f.cmp('ne',rc,f.c(layout.ERRORS['CLOSED'])))
    f.br(f.both(semantic,original_apply),'cancel',args,'cleanup',owners+[rc])
    args=f.block('convert',full);a,owners=args[:8],args[8:]
    s=loan(f,owners[0],True);call(f,'compact',[s]);call(f,'refresh',[s]);end(f,s)
    op=rd(f,a[4],16)
    f.br(f.cmp('le',op,f.c(6)),'map',args,'administrative',args+[op])
    args=f.block('map',full);a,owners=args[:8],args[8:]
    m,i=loan(f,owners[2],True),loan(f,owners[3],True)
    e,p=loan(f,owners[7]),loan(f,owners[8])
    frames,pool,work=[loan(f,owners[n],True) for n in [9,10,6]]
    rc=f.call('_pc_taf_run',[m,i,e,p,frames,pool,work]);end(f,m,i,e,p,frames,pool,work)
    rc=call(f,'frame_error',[rc])
    f.br(eq(f,rc,f.c(0)),'capacity',args,'frame_error',args+[rc])
    args=f.block('frame_error',full+['u64']);owners,rc=args[8:-1],args[-1]
    f.br(f.cmp('ge',rc,f.c(0x80001911)),'cancel',args,'cleanup',owners+[rc])
    args=f.block('administrative',full+['u64']);a,owners,op=args[:8],args[8:-1],args[-1]
    fw=loan(f,owners[9],True);call(f,'frames_init',[fw]);end(f,fw)
    f.br(eq(f,op,f.c(7)),'retire_success',a+owners,'capacity',a+owners)
    args=f.block('retire_success',full);owners=args[8:]
    mw=loan(f,owners[2],True);rc=f.call('pc_tts_alignment_frames_retire',[mw],'u32');end(f,mw)
    rc=call(f,'frame_error',[f.cast(rc,'u64')])
    f.br(eq(f,rc,f.c(0)),'capacity',args,'cleanup',owners+[rc])
    emit_step_publish(f,types,count)

def emit_step_publish(f,types,count):
    full=types+['buffer']*count
    args=f.block('cancel',full+['u64']);a,owners,original=args[:8],args[8:-1],args[-1]
    s,b=loan(f,owners[0],True),loan(f,owners[1],True);call(f,'cancel',[s,b]);end(f,s,b)
    m=loan(f,owners[2],True);rc=f.call('pc_tts_alignment_frames_retire',[m],'u32');end(f,m)
    rc=call(f,'frame_error',[f.cast(rc,'u64')])
    f.br(eq(f,rc,f.c(0)),'publish_states',args,'cleanup',owners+[rc])
    args=f.block('capacity',full);a,owners=args[:8],args[8:]
    views=[loan(f,owners[n]) for n in [0,1,2,7,9]]
    sizes=[rd(f,v,8) for v in views]+[rd(f,views[-1],32)];end(f,*views)
    total=f.add(f.c(80),f.add(sizes[0],f.add(sizes[1],sizes[2])))
    f.br(f.cmp('le',total,f.c(1048576)),'outputs',args+sizes,
         'cleanup',owners+[f.c(layout.ERRORS['PROFILE'])])
    args=f.block('outputs',full+['u64']*6);a,owners,sizes=args[:8],args[8:8+count],args[8+count:]
    fits=f.cmp('ge',length(f,a[0]),sizes[0])
    for index,n in [(1,sizes[1]),(2,sizes[2]),(5,sizes[3]),(6,sizes[4]),(7,sizes[5])]:
        fits=f.both(fits,f.cmp('ge',length(f,a[index]),n))
    f.br(fits,'publish_states',a+owners+[f.c(0)],'cleanup',owners+[f.c(layout.ERRORS['SMALL'])])
    args=f.block('publish_states',full+['u64']);a,owners,rc=args[:8],args[8:-1],args[-1]
    for index in range(4):
        private=loan(f,owners[index]);caller=loan(f,a[index])
        n=f.c(80)
        if index!=3:
            old,new=rd(f,caller,8),rd(f,private,8);n=f.sel(f.cmp('gt',old,new),old,new)
        end(f,caller)
        f.op('buffer.copy_range',[a[index],private,f.c(0,'usize'),f.c(0,'usize'),f.cast(n,'usize')]);end(f,private)
    f.br(eq(f,rc,f.c(0)),'publish_outputs',a+owners,'cleanup',owners+[rc])
    args=f.block('publish_outputs',full);a,owners=args[:8],args[8:]
    er,fr,pr=[loan(f,owners[index]) for index in [7,9,10]]
    for dest,src,n in [(a[5],er,rd(f,er,8)),(a[6],fr,rd(f,fr,8)),(a[7],pr,rd(f,fr,32))]:
        f.op('buffer.copy_range',[dest,src,f.c(0,'usize'),f.c(0,'usize'),f.cast(n,'usize')])
    end(f,er,fr,pr);f.j('cleanup',*owners,f.c(0))
    args=f.block('cleanup',['buffer']*count+['u64'])
    for owner in reversed(args[:-1]):clear(f,owner)
    f.ret(f.cast(args[-1],'u32'))

def authored(hepta):
    _,Builder,compact,render=segment.locked_toolchain(hepta)
    from hepta.hia_agent_assembly import _parse_assembly_document,_render_assembly_document
    base=segment.make_builder(Builder)
    class NativeBuilder(base):
        def expr(self,e):
            if isinstance(e,ast.Name) and e.id in CONSTANTS:return self.c(CONSTANTS[e.id])
            if isinstance(e,ast.Call) and isinstance(e.func,ast.Name):
                name=e.func.id
                if name in ('copy_bytes','move_within'):
                    args=[self.expr(x) for x in e.args]
                    if name=='move_within':
                        return self.op('buffer.move_within',[args[0]]+[self.cast(x,'usize') for x in args[1:]])
                    if args[0]==args[1]:
                        return self.op('buffer.move_within',[args[0]]+[self.cast(x,'usize') for x in args[2:]])
                    borrowed=None
                    if args[1][1]=='mutbuf':
                        borrowed=self.op('borrow.read',[args[1]],'readbuf');args[1]=borrowed
                    result=self.op('buffer.copy_range',args[:2]+[self.cast(x,'usize') for x in args[2:]])
                    if borrowed is not None:self.op('loan.end',[borrowed])
                    return result
                if name in self.signatures:
                    args=[self.expr(x) for x in e.args];sig=self.signatures[name]
                    if len(args)!=len(sig[0]):raise ValueError('call arity: '+name)
                    converted=[];borrows=[]
                    for value,typ in zip(args,sig[0],strict=True):
                        if value[1]=='mutbuf' and typ=='readbuf':
                            value=self.op('borrow.read',[value],'readbuf');borrows.append(value)
                        elif value[1]!=typ:value=self.cast(value,typ)
                        converted.append(value)
                    result=self.op('call',converted,sig[1],function=self.names[name])
                    for value in reversed(borrows):self.op('loan.end',[value])
                    return result
            return super().expr(e)
    segment_nodes=[n for n in ast.parse((HERE/'segment_map_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    bank_nodes=[n for n in ast.parse((HERE/'word_completion_bank_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    nodes=[n for n in ast.parse((HERE/'tts_alignment_aggregate_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    names={n.name:'_pc_tsm_'+n.name for n in segment_nodes}
    signatures={n.name:([a.annotation.id for a in n.args.args],n.returns.id) for n in segment_nodes}
    names.update({n:'_pc_tsm_'+n for n in segment.FOREIGN});signatures.update(segment.FOREIGN)
    for alias,original in [('char_at','at'),('map_complete','complete'),('map_belongs','belongs'),('trim_lead','lead')]:
        names[alias]=names[original];signatures[alias]=signatures[original]
    for alias,original in [('bank_locate','locate'),('bank_init','initialize'),('bank_unpack','unpack_record'),('bank_put','put_record'),('bank_remove','remove_record')]:
        n=next(x for x in bank_nodes if x.name==original)
        names[alias]='_pc_wcb_'+original;signatures[alias]=([a.annotation.id for a in n.args.args],n.returns.id)
    for alias,public,types in [('f64_mul','pc_f64_mul',['u64','u64']),('f64_to_u64','pc_f64_to_u64',['u64'])]:
        names[alias]=public;signatures[alias]=(types,'u64')
    for alias,types in [('tracker_new',['readbuf','readbuf','mutbuf','mutbuf']),('tracker_word',['mutbuf','mutbuf','readbuf','u64','u64'])]:
        names[alias]='_tta_'+alias;signatures[alias]=(types,'u64')
    for n in nodes:
        names[n.name]='_tta_'+n.name;signatures[n.name]=([a.annotation.id for a in n.args.args],n.returns.id)
    functions=[]
    for node in nodes:
        b=NativeBuilder(node,names,signatures);b.statements(node.body)
        functions.append(dict(name=names[node.name],params=[b.param(x) for x in b.params],returns=[b.returns],
            effects=['alloc','read','write','trap'],entry='b0',blocks=b.blocks))
    extras=[];tracker_adapters(extras);emit_validation(extras);frame_new_adapter(extras);emit_new(extras);emit_step(extras)
    functions.extend(_parse_assembly_document('hia-asm.v1 hepta.hia.program.v8 aggregate_adapters\n'+''.join(extras))['functions'])
    own={f['name'] for f in functions}
    previous=[]
    for dep in DEPENDENCIES:
        previous.extend(_parse_assembly_document((ROOT/'hia'/f'{dep}.hia').read_text())['functions'])
    inventory={fn['name']:fn for fn in previous+functions}
    if len(inventory)!=len(previous)+len(functions):raise ValueError('duplicate author function')
    selected=set()
    def reach(name):
        if name in selected:return
        selected.add(name)
        if name not in inventory:raise ValueError('missing author callee: '+name)
        for block in inventory[name]['blocks']:
            for op in block['ops']:
                if op['op']=='call':reach(op['attrs']['function'])
    for name in own:reach(name)
    closed=[fn for fn in previous+functions if fn['name'] in selected]
    doc=compact(dict(schema='hepta.hia.program.v8',module='pipecat_tts_alignment_aggregate',functions=closed))
    doc=dict(doc,functions=[f for f in doc['functions'] if f['name'] in own])
    # This open author unit grants no execution authority. Its complete Core
    # is verified above and again by the final public checked composition.
    source=_render_assembly_document(doc)
    if _parse_assembly_document(source)!=doc:raise ValueError('author unit round trip changed Core')
    if len(source.splitlines())>16384:raise ValueError('aggregate author unit exceeds locked 16384 lines')
    return source,doc

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--hepta',default=os.environ.get('PIPECAT_HEPTA_ROOT'));p.add_argument('--check',action='store_true')
    a=p.parse_args()
    if not a.hepta:p.error('--hepta or PIPECAT_HEPTA_ROOT required')
    source,doc=authored(a.hepta)
    def save(path,raw):
        if a.check:
            if path.read_bytes()!=raw:raise ValueError('generated source differs: '+str(path))
        else:
            temporary=path.with_name(path.name+'.writing')
            with temporary.open('wb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
            os.replace(temporary,path)
    save(HERE/'tts_alignment_aggregate.hia',source.encode())
    save(HERE/'tts_alignment_aggregate.abi.json',composition.wire(composition.abi()))
    save(HERE/'tts_alignment_aggregate.inputs.json',composition.wire(composition.plan()[0]))
    print(json.dumps(dict(status='AUTHORING_ONLY',functions=len(doc['functions']),lines=len(source.splitlines()),
        bytes=len(source.encode()),max_block_parameters=max(len(b['params']) for f in doc['functions'] for b in f['blocks']))))
if __name__=='__main__':main()
