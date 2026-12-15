#!/usr/bin/env python3
"""Author original TtsAlignmentFrames transitions in checked native HIA."""
from __future__ import annotations
import argparse,ast,json,os,sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(HERE))
import generate_segment_map as segment
from generate_word_completion import F,loan,end,allocate,cleanup,eq,length,cp
from tts_alignment_frames_layout import *
DEPENDENCIES=['protocol/utf8','numeric/float64_ops','text/tts_frame_identity']
PUBLIC=['pc_tts_alignment_frames_'+x for x in ('new','validate','convert','retire','clear')]

def mask(offsets):return sum(1<<(n//8) for n in set(offsets))
COMMON=[0,8,16,24,32,40,48,56,64,72,80,88,96,320,328]
WORD=[104,112,120,128,136,144,152,160,168,176,184,192,200,208,216,240,248,256,264,336,344,352]
CONSTANTS=dict(EVENT_MAGIC=EVENT_MAGIC,FRAME_MAGIC=FRAME_MAGIC,MAPPER_MAGIC=MAPPER_MAGIC,
 E_INPUT=ERRORS['BAD_INPUT'],E_STATE=ERRORS['BAD_STATE'],E_SMALL=ERRORS['SMALL'],
 E_PROFILE=ERRORS['PROFILE'],E_INTERNAL=ERRORS['INTERNAL'],E_LIMITS=ERRORS['INVALID_LIMITS'],
 E_CONTEXT=ERRORS['UNKNOWN_CONTEXT'],E_SEGMENT=ERRORS['UNKNOWN_SEGMENT'],E_ANCHORS=ERRORS['FRAME_ANCHORS'],
 MASK_PROMOTED=mask(COMMON+[208,216,224,232,240,248,336,344]),
 MASK_WORD=mask(COMMON+WORD),
 MASK_PROGRESS=mask(COMMON+[120,192,200,224,232,272,280,288,296]),
 MASK_SKIPPED=mask(COMMON+[192,200,224,232,240,248,304,312,344,360]),
 MASK_UNMATCHED=mask([n for n in COMMON if n not in (40,48,56)]+[192,200,208,216,336]),
 BOOL_MASK=mask([32,72,80,96,104,112,128,136,168,192,336,344,352,360]))
CONSTANTS.update({'PREFIX_'+n:len(c)+1 for n,c in zip(('AGGREGATE','WORD','PROGRESS','DIAGNOSTIC'),FRAME_CLASSES)})

def call(f,name,args,t='u64'):return f.call('_pc_taf_'+name,args,t)
def rd(f,b,at,mutable=False):return f.call('_pc_tfi_getm' if mutable else '_pc_tfi_getr',[b,f.c(at)])

def emit_bridges(out):
    f=F('_pc_taf_utf8',['readbuf','u64','u64'])
    p,a,b=f.p;f.ret(f.cast(f.call('pc_utf8_validate_range',[p,f.cast(a,'usize'),f.cast(b,'usize')],'u32'),'u64'));out.append(f.end())
    f=F('_pc_taf_copy_context',['mutbuf','mutbuf','u64'])
    s,p,at=f.p;sr=loan(f,s);size=rd(f,sr,72)
    f.op('buffer.copy_range',[p,sr,f.cast(at,'usize'),f.c(128,'usize'),f.cast(size,'usize')]);end(f,sr)
    f.ret(f.c(0));out.append(f.end())
    f=F('_pc_taf_name_prefix',['mutbuf','u64','u64'])
    p,at,k=f.p
    for i in range(3):
        f.br(eq(f,k,f.c(i)),'kind'+str(i),[p,at],'next'+str(i),[p,at,k])
        p,at,k=f.block('next'+str(i),['mutbuf','u64','u64'])
    f.j('kind3',p,at)
    for i,text in enumerate(FRAME_CLASSES):
        p,at=f.block('kind'+str(i),['mutbuf','u64'])
        for j,b in enumerate((text+'#').encode('ascii')):
            f.op('buffer.store',[p,f.cast(f.add(at,f.c(j)),'usize'),f.c(b,'u8')])
        f.ret(f.c(len(text)+1))
    out.append(f.end())

def emit_run(out):
    types=['mutbuf','mutbuf','readbuf','readbuf','mutbuf','mutbuf','mutbuf']
    f=F('_pc_taf_run',types)
    s,d,e,p,fr,fp,w=f.p;sr,dr=loan(f,s),loan(f,d)
    status=call(f,'state_valid',[sr,dr]);end(f,sr,dr)
    f.br(eq(f,status,f.c(0)),'events',f.p,'return',[status])
    a=f.block('events',types);status=call(f,'events_valid',a[2:4])
    f.br(eq(f,status,f.c(0)),'run',a,'return',[status])
    a=f.block('run',types);f.ret(call(f,'run_impl',a))
    status,=f.block('return',['u64']);f.ret(status);out.append(f.end())

def emit_simple(out):
    types=['readbuf','u64','u64','u64','u32','u64','readbuf','mutbuf']
    f=F('pc_tts_alignment_frames_new',types,'u32')
    a=list(f.p);a[4]=f.cast(a[4],'u64');f.ret(f.cast(call(f,'initialize',a),'u32'));out.append(f.end())
    f=F('pc_tts_alignment_frames_validate',['readbuf','readbuf'],'u32')
    f.ret(f.cast(call(f,'state_valid',f.p),'u32'));out.append(f.end())
    for clear in (False,True):
        f=F('pc_tts_alignment_frames_'+('clear' if clear else 'retire'),['mutbuf'],'u32')
        s,=f.p;sr=loan(f,s);status=call(f,'state_shape',[sr]);end(f,sr)
        f.br(eq(f,status,f.c(0)),'write',[s],'return',[status])
        s,=f.block('write',['mutbuf'])
        if clear:
            used=rd(f,s,8,True)
            f.op('buffer.fill_range',[s,f.c(0,'usize'),f.cast(used,'usize'),f.c(0,'u8')])
        else:call(f,'retire_impl',[s])
        f.ret(f.c(0,'u32'))
        status,=f.block('return',['u64']);f.ret(f.cast(status,'u32'));out.append(f.end())

def emit_convert(out):
    types=['mutbuf','mutbuf','readbuf','readbuf','mutbuf','mutbuf']
    f=F('pc_tts_alignment_frames_convert',types,'u32',alloc=True)
    s,d,e,p,fr,fp=f.p;sr,dr=loan(f,s),loan(f,d)
    status=call(f,'state_valid',[sr,dr]);end(f,sr,dr)
    f.br(eq(f,status,f.c(0)),'events',f.p,'return',[status])
    a=f.block('events',types);status=call(f,'events_valid',a[2:4])
    f.br(eq(f,status,f.c(0)),'allocate',a,'return',[status])
    a=f.block('allocate',types);owners=[]
    for i,size in enumerate([MAX_EXTENT,IDENTITY_BYTES,MAX_EXTENT,MAX_EXTENT,256]):
        owner,ok=allocate(f,f.c(size));owners.append(owner)
        f.br(ok,'allocated'+str(i),a+owners,'fail'+str(i),owners)
        values=f.block('allocated'+str(i),types+['buffer']*(i+1));a,owners=values[:6],values[6:]
    s,d,e,p,fr,fp=a;so,do,fo,po,wo=owners
    sr,dr,sw,dw=loan(f,s),loan(f,d),loan(f,so,True),loan(f,do,True)
    cp(f,sw,sr,rd(f,sr,8));cp(f,dw,dr,f.c(80));end(f,sr,dr,sw,dw)
    sw,dw,fw,pw,ww=[loan(f,x,True) for x in owners]
    status=call(f,'run',[sw,dw,e,p,fw,pw,ww]);end(f,sw,dw,fw,pw,ww)
    semantic=f.either(eq(f,status,f.c(ERRORS['UNKNOWN_CONTEXT'])),f.either(eq(f,status,f.c(ERRORS['UNKNOWN_SEGMENT'])),eq(f,status,f.c(ERRORS['FRAME_ANCHORS']))))
    f.br(f.either(eq(f,status,f.c(0)),semantic),'state_capacity',a+owners+[status],'cleanup',owners+[status])
    a=f.block('state_capacity',types+['buffer']*5+['u64']);s,d,e,p,fr,fp,so,do,fo,po,wo,status=a
    sr=loan(f,so);need=rd(f,sr,8);end(f,sr)
    f.br(f.cmp('le',need,length(f,s)),'output_capacity',a,'cleanup',[so,do,fo,po,wo,f.c(ERRORS['SMALL'])])
    a=f.block('output_capacity',types+['buffer']*5+['u64']);s,d,e,p,fr,fp,so,do,fo,po,wo,status=a
    f.br(eq(f,status,f.c(0)),'measure',a,'publish_state',a)
    a=f.block('measure',types+['buffer']*5+['u64']);s,d,e,p,fr,fp,so,do,fo,po,wo,status=a
    rr=loan(f,fo);rows,pool=rd(f,rr,8),rd(f,rr,32);end(f,rr)
    fits=f.both(f.cmp('le',rows,length(f,fr)),f.cmp('le',pool,length(f,fp)))
    f.br(fits,'publish_outputs',a,'cleanup',[so,do,fo,po,wo,f.c(ERRORS['SMALL'])])
    a=f.block('publish_outputs',types+['buffer']*5+['u64']);s,d,e,p,fr,fp,so,do,fo,po,wo,status=a
    rr,pr=loan(f,fo),loan(f,po);cp(f,fr,rr,rd(f,rr,8));cp(f,fp,pr,rd(f,rr,32));end(f,rr,pr)
    f.j('publish_state',*a)
    a=f.block('publish_state',types+['buffer']*5+['u64']);s,d,e,p,fr,fp,so,do,fo,po,wo,status=a
    sr,dr=loan(f,so),loan(f,do);call(f,'publish_state',[s,d,sr,dr]);end(f,sr,dr)
    f.j('cleanup',so,do,fo,po,wo,status)
    a=f.block('cleanup',['buffer']*5+['u64']);cleanup(f,a[:-1],a[-1])
    for i in range(5):
        owners=f.block('fail'+str(i),['buffer']*(i+1));cleanup(f,owners,f.c(ERRORS['ALLOC']))
    status,=f.block('return',['u64']);f.ret(f.cast(status,'u32'));out.append(f.end())

def generate(hepta):
    _,Builder,compact,render=segment.locked_toolchain(hepta)
    from hepta.hia_agent_assembly import _parse_assembly_document
    base=segment.make_builder(Builder)
    class FramesBuilder(base):
        def expr(self,e):
            if isinstance(e,ast.Name) and e.id in CONSTANTS:return self.c(CONSTANTS[e.id])
            if isinstance(e,ast.Call) and isinstance(e.func,ast.Name) and e.func.id=='move_within':
                args=[self.expr(x) for x in e.args]
                return self.op('buffer.move_within',[args[0]]+[self.cast(x,'usize') for x in args[1:]])
            return super().expr(e)
    nodes=[n for n in ast.parse((HERE/'tts_alignment_frames_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    identity=[n for n in ast.parse((HERE/'tts_frame_identity_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    names={n.name:'_pc_tfi_'+n.name for n in identity}
    names.update({n.name:'_pc_taf_'+n.name for n in nodes})
    names.update(identity_valid='_pc_tfi_valid',utf8='_pc_taf_utf8',copy_context='_pc_taf_copy_context',name_prefix='_pc_taf_name_prefix',f64_u64='pc_f64_from_u64',f64_div='pc_f64_div')
    signatures={n.name:([a.annotation.id for a in n.args.args],n.returns.id) for n in identity+nodes}
    signatures.update(identity_valid=(['readbuf'],'u64'),utf8=(['readbuf','u64','u64'],'u64'),copy_context=(['mutbuf','mutbuf','u64'],'u64'),name_prefix=(['mutbuf','u64','u64'],'u64'),f64_u64=(['u64'],'u64'),f64_div=(['u64','u64'],'u64'))
    functions=[]
    for node in nodes:
        b=FramesBuilder(node,names,signatures);b.statements(node.body)
        functions.append(dict(name=names[node.name],params=[b.param(p) for p in b.params],returns=[b.returns],effects=['read','write','trap'],entry='b0',blocks=b.blocks))
    extras=[];emit_bridges(extras);emit_run(extras);emit_simple(extras);emit_convert(extras)
    functions.extend(_parse_assembly_document('hia-asm.v1 hepta.hia.program.v8 frames_extra\n'+''.join(extras))['functions'])
    own={f['name'] for f in functions};previous=[]
    for name in DEPENDENCIES:previous.extend(_parse_assembly_document((ROOT/'hia'/f'{name}.hia').read_text())['functions'])
    doc=compact(dict(schema='hepta.hia.program.v8',module='pipecat_tts_alignment_frames',functions=previous+functions))
    assembled=render(doc);lines=[assembled.splitlines()[0]];keep=False
    for line in assembled.splitlines()[1:]:
        if line.startswith('fn '):keep=line[3:line.index('(')] in own
        if keep:lines.append(line)
    exact_lines=len(lines)+sum(len((ROOT/'hia'/f'{n}.hia').read_text().splitlines())-1 for n in DEPENDENCIES)
    count=len(doc['functions'])
    if count>128 or exact_lines>16384:raise ValueError(f'fixed standalone profile exceeded: {count} functions / {exact_lines} lines')
    abi=dict(schema='pipecat.hia.abi.v1',dependencies=DEPENDENCIES,borrowed_exports=[dict(name=n,max_extent=MAX_EXTENT) for n in PUBLIC])
    return '\n'.join(lines)+'\n',json.dumps(abi,indent=2)+'\n',dict(module_functions=len(own),closure_functions=count,closure_lines=exact_lines,max_block_parameters=max(len(b['params']) for f in doc['functions'] for b in f['blocks']))

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--hepta',default=os.environ.get('PIPECAT_HEPTA_ROOT'));p.add_argument('--check',action='store_true');a=p.parse_args()
    if not a.hepta:p.error('--hepta or PIPECAT_HEPTA_ROOT required')
    source,abi,budget=generate(a.hepta)
    for path,value in [(HERE/'tts_alignment_frames.hia',source),(HERE/'tts_alignment_frames.abi.json',abi)]:
        if a.check:
            if path.read_text()!=value:raise ValueError('generated frame source differs: '+str(path))
        else:path.write_text(value)
    print(json.dumps(dict(status='PASS',**budget)),flush=True)
if __name__=='__main__':main()
