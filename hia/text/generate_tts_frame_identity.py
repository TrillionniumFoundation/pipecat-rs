#!/usr/bin/env python3
"""Author the singleton runtime's native context and TTS Frame counters."""
from __future__ import annotations
import argparse,ast,json,os,sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import generate_segment_map as segment
from tts_alignment_frames_layout import IDENTITY_MAGIC,ERRORS,MAX_EXTENT
sys.path.insert(0,str(HERE.parent/'protocol'))
from generate_json_number_format import F
CONSTANTS=dict(IDENTITY_MAGIC=IDENTITY_MAGIC,E_STATE=ERRORS['BAD_STATE'],
               E_SMALL=ERRORS['SMALL'],E_EXHAUSTED=ERRORS['IDENTITY_EXHAUSTED'])
PUBLIC=['pc_tts_frame_identity_'+s for s in ('init','validate','issue_context')]

def generate(hepta):
    _,Builder,compact,render=segment.locked_toolchain(hepta)
    from hepta.hia_agent_assembly import _parse_assembly_document
    base=segment.make_builder(Builder)
    class IdentityBuilder(base):
        def expr(self,e):
            if isinstance(e,ast.Name) and e.id in CONSTANTS:return self.c(CONSTANTS[e.id])
            return super().expr(e)
    nodes=[n for n in ast.parse((HERE/'tts_frame_identity_core.py').read_text()).body if isinstance(n,ast.FunctionDef)]
    names={n.name:'_pc_tfi_'+n.name for n in nodes}
    sigs={n.name:([a.annotation.id for a in n.args.args],n.returns.id) for n in nodes}
    functions=[]
    for node in nodes:
        b=IdentityBuilder(node,names,sigs);b.statements(node.body)
        functions.append(dict(name=names[node.name],params=[b.param(p) for p in b.params],returns=[b.returns],
            effects=['read','write','trap'],entry='b0',blocks=b.blocks))
    extra=[]
    for name,target,kind in [('init','initialize','mutbuf'),('validate','valid','readbuf')]:
        f=F('pc_tts_frame_identity_'+name,[kind],'u32');f.ret(f.cast(f.call('_pc_tfi_'+target,f.p),'u32'));extra.append(f.end())
    f=F('pc_tts_frame_identity_issue_context',['mutbuf','mutbuf'],'u32')
    p,o=f.p;view=f.op('borrow.read',[p],'readbuf');status=f.call('_pc_tfi_valid',[view]);f.op('loan.end',[view])
    f.br(f.cmp('eq',status,f.c(0)),'issue',f.p,'return',[status])
    p,o=f.block('issue',['mutbuf','mutbuf']);f.ret(f.cast(f.call('_pc_tfi_issue_context',[p,o]),'u32'))
    status,=f.block('return',['u64']);f.ret(f.cast(status,'u32'));extra.append(f.end())
    functions.extend(_parse_assembly_document('hia-asm.v1 hepta.hia.program.v8 identity_extra\n'+''.join(extra))['functions'])
    doc=compact(dict(schema='hepta.hia.program.v8',module='pipecat_tts_frame_identity',functions=functions))
    source=render(doc);count=len(functions);lines=len(source.splitlines())
    if count>128 or lines>16384:raise ValueError('fixed standalone identity profile exceeded')
    abi=dict(schema='pipecat.hia.abi.v1',dependencies=[],borrowed_exports=[dict(name=n,max_extent=MAX_EXTENT) for n in PUBLIC])
    return source,json.dumps(abi,indent=2)+'\n',dict(closure_functions=count,closure_lines=lines,
        max_block_parameters=max(len(b['params']) for f in doc['functions'] for b in f['blocks']))

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--hepta',default=os.environ.get('PIPECAT_HEPTA_ROOT'));p.add_argument('--check',action='store_true');a=p.parse_args()
    if not a.hepta:p.error('--hepta or PIPECAT_HEPTA_ROOT required')
    source,abi,budget=generate(a.hepta)
    for path,value in [(HERE/'tts_frame_identity.hia',source),(HERE/'tts_frame_identity.abi.json',abi)]:
        if a.check:
            if path.read_text()!=value:raise ValueError('generated identity source differs: '+str(path))
        else:path.write_text(value)
    print(json.dumps(dict(status='PASS',**budget)),flush=True)
if __name__=='__main__':main()
