#!/usr/bin/env python3
"""Author the compact bank of exact, qualified WordCompletionTracker states."""
from __future__ import annotations
import argparse,ast,json,os,sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(HERE))
import generate_segment_map as segment
import generate_word_completion as tracker
from generate_word_completion import F,loan,end,allocate,cleanup,rd,eq

TRACKER_BYTES=135424
MAP_BYTES=528672
BANK,PAIR,MISSING,SMALL,ALLOC,PROFILE=range(0x80001701,0x80001707)
CONSTANTS=dict(segment.CONSTANTS,TRACKER_BYTES=TRACKER_BYTES,MAP_BYTES=MAP_BYTES,
 BANK_MAGIC=0x31424357,TRACKER_MAGIC=0x31544357,MAP_MAGIC=0x31534d54,
 E_BANK=BANK,E_PAIR=PAIR,E_MISSING=MISSING,E_SMALL=SMALL,E_ALLOC=ALLOC,E_PROFILE=PROFILE)
PUBLIC=['pc_word_completion_bank_'+x for x in ['init','validate','used','put','unpack','remove','clear']]
DEPENDENCIES=['protocol/utf8','text/markup','text/alnum','text/segment_map','text/word_completion']

def call(f,name,args,t='u64'):return f.call('_pc_wcb_'+name,args,t)

def emit_validation(out):
    f=F('_pc_wcb_restore_valid',['readbuf','u64','mutbuf','mutbuf'])
    b,at,t,m=f.p;call(f,'restore',[b,at,t,m])
    tr,mr=loan(f,t),loan(f,m)
    result=f.call('_pc_wct_valid',[tr,mr]);end(f,tr,mr)
    f.ret(result);out.append(f.end())
    f=F('pc_word_completion_bank_validate',['readbuf'],'u32',alloc=True)
    b,=f.p;status=call(f,'structure',[b])
    f.br(eq(f,status,f.c(0)),'empty',[b],'return',[status])
    b,=f.block('empty',['readbuf'])
    f.br(eq(f,rd(f,b,16),f.c(0)),'return',[f.c(0)],'allocate',[b])
    a=f.block('allocate',['readbuf']);owners=[]
    for i,size in enumerate([TRACKER_BYTES,MAP_BYTES]):
        owner,ok=allocate(f,f.c(size));owners.append(owner)
        f.br(ok,'allocated'+str(i),a+owners,'fail'+str(i),owners)
        a=f.block('allocated'+str(i),['readbuf']+['buffer']*(i+1));owners=a[1:];a=a[:1]
    b=a[0];to,mo=owners;tw,mw=loan(f,to,True),loan(f,mo,True)
    status=call(f,'check',[b,tw,mw]);end(f,tw,mw);cleanup(f,owners,status)
    for i in range(2):
        owners=f.block('fail'+str(i),['buffer']*(i+1));cleanup(f,owners,f.c(ALLOC))
    status,=f.block('return',['u64']);f.ret(f.cast(status,'u32'));out.append(f.end())

def emit_public(out):
    f=F('pc_word_completion_bank_init',['mutbuf'],'u32')
    f.ret(f.cast(call(f,'initialize',f.p),'u32'));out.append(f.end())
    f=F('pc_word_completion_bank_used',['readbuf'],'u32',alloc=True)
    b,=f.p;status=f.call('pc_word_completion_bank_validate',[b],'u32')
    f.br(eq(f,status,f.c(0,'u32')),'read',[b],'return',[status])
    b,=f.block('read',['readbuf']);f.ret(f.cast(rd(f,b,8),'u32'))
    status,=f.block('return',['u32']);f.ret(status);out.append(f.end())
    f=F('pc_word_completion_bank_put',['mutbuf','u64','readbuf','readbuf'],'u32',alloc=True)
    b,key,t,m=f.p;br=loan(f,b);status=f.call('pc_word_completion_bank_validate',[br],'u32');end(f,br)
    f.br(eq(f,status,f.c(0,'u32')),'pair',f.p,'return',[status])
    a=f.block('pair',['mutbuf','u64','readbuf','readbuf']);b,key,t,m=a
    status=call(f,'pair',[t,m])
    f.br(eq(f,status,f.c(0)),'write',a,'return',[f.cast(status,'u32')])
    b,key,t,m=f.block('write',['mutbuf','u64','readbuf','readbuf'])
    br=loan(f,b);at=call(f,'locate',[br,key]);end(f,br)
    f.ret(f.cast(call(f,'put_record',[b,key,t,m,at]),'u32'))
    status,=f.block('return',['u32']);f.ret(status);out.append(f.end())
    f=F('pc_word_completion_bank_unpack',['readbuf','u64','mutbuf','mutbuf'],'u32',alloc=True)
    b,key,t,m=f.p;status=f.call('pc_word_completion_bank_validate',[b],'u32')
    f.br(eq(f,status,f.c(0,'u32')),'write',f.p,'return',[status])
    b,key,t,m=f.block('write',['readbuf','u64','mutbuf','mutbuf']);at=call(f,'locate',[b,key])
    f.ret(f.cast(call(f,'unpack_record',[b,key,t,m,at]),'u32'))
    status,=f.block('return',['u32']);f.ret(status);out.append(f.end())
    f=F('pc_word_completion_bank_remove',['mutbuf','u64'],'u32',alloc=True)
    b,key=f.p;br=loan(f,b);status=f.call('pc_word_completion_bank_validate',[br],'u32');end(f,br)
    f.br(eq(f,status,f.c(0,'u32')),'write',f.p,'return',[status])
    b,key=f.block('write',['mutbuf','u64']);br=loan(f,b);at=call(f,'locate',[br,key]);end(f,br)
    f.ret(f.cast(call(f,'remove_record',[b,key,at]),'u32'))
    status,=f.block('return',['u32']);f.ret(status);out.append(f.end())
    f=F('pc_word_completion_bank_clear',['mutbuf'],'u32')
    b,=f.p;br=loan(f,b);status=call(f,'structure',[br]);end(f,br)
    f.br(eq(f,status,f.c(0)),'write',[b],'return',[status])
    b,=f.block('write',['mutbuf']);f.ret(f.cast(call(f,'erase',[b]),'u32'))
    status,=f.block('return',['u64']);f.ret(f.cast(status,'u32'));out.append(f.end())

def generate(hepta):
    _,Builder,compact,render=segment.locked_toolchain(hepta)
    from hepta.hia_agent_assembly import _parse_assembly_document
    base=segment.make_builder(Builder)
    class BankBuilder(base):
        def expr(self,e):
            if isinstance(e,ast.Name) and e.id in CONSTANTS:return self.c(CONSTANTS[e.id])
            if isinstance(e,ast.Call) and isinstance(e.func,ast.Name) and e.func.id=='move_within':
                args=[self.expr(x) for x in e.args]
                return self.op('buffer.move_within',[args[0]]+[self.cast(x,'usize') for x in args[1:]])
            return super().expr(e)
    foreign=[n for n in ast.parse((HERE/'segment_map_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    nodes=[n for n in ast.parse((HERE/'word_completion_bank_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    names={n.name:'_pc_tsm_'+n.name for n in foreign};names.update({n.name:'_pc_wcb_'+n.name for n in nodes})
    names.update(tracker_valid='_pc_wct_valid',restore_valid='_pc_wcb_restore_valid')
    sigs={n.name:([a.annotation.id for a in n.args.args],n.returns.id) for n in foreign+nodes}
    sigs.update(tracker_valid=(['readbuf','readbuf'],'u64'),restore_valid=(['readbuf','u64','mutbuf','mutbuf'],'u64'))
    functions=[]
    for node in nodes:
        b=BankBuilder(node,names,sigs);b.statements(node.body)
        functions.append(dict(name=names[node.name],params=[b.param(p) for p in b.params],returns=[b.returns],
            effects=['read','write','trap'],entry='b0',blocks=b.blocks))
    extras=[];emit_validation(extras);emit_public(extras)
    functions.extend(_parse_assembly_document('hia-asm.v1 hepta.hia.program.v8 bank_extra\n'+''.join(extras))['functions'])
    own={f['name'] for f in functions};previous=[]
    for name in DEPENDENCIES:previous.extend(_parse_assembly_document((ROOT/'hia'/f'{name}.hia').read_text())['functions'])
    doc=compact(dict(schema='hepta.hia.program.v8',module='pipecat_word_completion_bank',functions=previous+functions))
    assembled=render(doc);lines=[assembled.splitlines()[0]];keep=False
    for line in assembled.splitlines()[1:]:
        if line.startswith('fn '):keep=line[3:line.index('(')] in own
        if keep:lines.append(line)
    exact_lines=len(lines)+sum(len((ROOT/'hia'/f'{n}.hia').read_text().splitlines())-1 for n in DEPENDENCIES)
    count=len(doc['functions'])
    if count>256 or exact_lines>16384:raise ValueError(f'locked hosted profile exceeded: {count} functions / {exact_lines} lines')
    abi=dict(schema='pipecat.hia.abi.v1',dependencies=['text/word_completion'],
        borrowed_exports=[dict(name=n,max_extent=1048576) for n in PUBLIC])
    return '\n'.join(lines)+'\n',json.dumps(abi,indent=2)+'\n',dict(module_functions=len(own),
        closure_functions=count,closure_lines=exact_lines,compacted_closure_lines=len(assembled.splitlines()),
        cold_128_function_profile=count<=128,
        max_block_parameters=max(len(b['params']) for f in doc['functions'] for b in f['blocks']))

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--hepta',default=os.environ.get('PIPECAT_HEPTA_ROOT'));p.add_argument('--check',action='store_true');a=p.parse_args()
    if not a.hepta:p.error('--hepta or PIPECAT_HEPTA_ROOT required')
    source,abi,budget=generate(a.hepta)
    for path,value in [(HERE/'word_completion_bank.hia',source),(HERE/'word_completion_bank.abi.json',abi)]:
        if a.check:
            if path.read_text()!=value:raise ValueError('generated source differs: '+str(path))
        else:path.write_text(value)
    print(json.dumps(dict(status='PASS',**budget)),flush=True)
if __name__=='__main__':main()
