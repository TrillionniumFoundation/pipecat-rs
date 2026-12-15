#!/usr/bin/env python3
"""Own atomic CompletionRequest schema, Context policy and Bedrock resolution."""
from pathlib import Path
import argparse,hashlib,json,sys
HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
sys.path.insert(0,str(ROOT/'protocol'))
from generate_json_number_format import F as BaseF
from generate_json_normalize import allocate,borrow,cleanup,end_loans
from generate_completion_request_json import split_functions,strict_object,NAME
MAX=1<<20
FOREST,INDEX,SCHEMA,SMALL,ALLOC,LIMIT,INTERNAL=range(0x80001201,0x80001208)
EXPORTS=['pc_bedrock_admission_size','pc_bedrock_admission_extract']
class F(BaseF):
 def __init__(self,*a,**kw):self.constants={};super().__init__(*a,**kw)
 def block(self,*a,**kw):self.constants={};return super().block(*a,**kw)
 def c(self,n,t='u64'):
  key=(t,n)
  if key not in self.constants:self.constants[key]=super().c(n,t)
  return self.constants[key]
def eq(f,a,b):return f.cmp('eq',a,b)
def load(f,b,at):return f.call('_vf_load',[b,f.c(at,'usize'),f.c(4,'usize')])
def length(f,b):return f.cast(f.op('buffer.len',[b],'usize'),'u64')
def mapped(f,status,stage):
 if stage=='request':
  known=f.both(f.cmp('ge',status,f.c(0x80000e01,'u32')),f.cmp('le',status,f.c(0x80000e06,'u32')))
  known=f.both(known,f.cmp('ne',status,f.c(0x80000e04,'u32')));delta=0x400
 elif stage=='context_extract':
  known=f.either(eq(f,status,f.c(0x80000c03,'u32')),f.either(eq(f,status,f.c(0x80000c05,'u32')),eq(f,status,f.c(0x80000c06,'u32'))));delta=0x600
 else:
  upper=0x80000b20 if stage=='context_policy' else 0x80000b1b
  known=f.both(f.cmp('ge',status,f.c(0x80000b10,'u32')),f.cmp('le',status,f.c(upper,'u32')));delta=0x700 if stage=='context_policy' else 0x720
 return f.sel(known,f.add(status,f.c(delta,'u32'),'u32'),f.c(INTERNAL,'u32'),'u32')
def wrapper_source():
 out=['hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_admission\n']
 t=['readbuf','readbuf','u32','mutbuf','mutbuf','mutbuf','mutbuf','u32'];f=F('_ba_drive',t,'u32',alloc=True)
 fields,fok=allocate(f,f.c(128,'usize'));meta,mok=allocate(f,f.c(32,'usize'));resolved,rok=allocate(f,f.c(64,'usize'));owners=[fields,meta,resolved]
 f.br(f.both(f.both(fok,mok),rok),'request',f.p+owners,'first_cleanup',owners+[f.c(ALLOC,'u32')]);first=t+['buffer']*3
 a=f.block('request',first);n,p,root,d,q,r,m,writing,fields,meta,resolved=a;fv,mv=borrow(f,fields,True),borrow(f,meta,True)
 status=f.call('pc_completion_request_value_extract',[n,p,root,fv,mv],'u32');end_loans(f,fv,mv)
 f.br(eq(f,status,f.c(0,'u32')),'context_allocate',a,'first_cleanup',a[-3:]+[mapped(f,status,'request')])
 a=f.block('context_allocate',first);n,p,root,d,q,r,m,writing,fields,meta,resolved=a;mv=borrow(f,meta);dbytes,pbytes=load(f,mv,8),load(f,mv,12);end_loans(f,mv)
 desc,dok=allocate(f,f.cast(dbytes,'usize'));pool,pok=allocate(f,f.cast(pbytes,'usize'));f.br(f.both(dok,pok),'context_extract',a+[desc,pool],'all_cleanup',a[-3:]+[desc,pool,f.c(ALLOC,'u32')]);owned=t+['buffer']*5
 a=f.block('context_extract',owned);n,p,root,d,q,r,m,writing,fields,meta,resolved,desc,pool=a;mv=borrow(f,meta);context_root=f.cast(load(f,mv,4),'u32');end_loans(f,mv)
 dv,pv,mv=[borrow(f,x,True) for x in [desc,pool,meta]];status=f.call('pc_context_value_extract',[n,p,context_root,dv,pv,mv],'u32');end_loans(f,dv,pv,mv)
 f.br(eq(f,status,f.c(0,'u32')),'context_policy',a,'all_cleanup',a[-5:]+[mapped(f,status,'context_extract')])
 a=f.block('context_policy',owned);n,p,root,d,q,r,m,writing,fields,meta,resolved,desc,pool=a;dv,pv=borrow(f,desc),borrow(f,pool)
 status=f.call('pc_context_validate',[dv,pv,n,p],'u32');end_loans(f,dv,pv)
 f.br(eq(f,status,f.c(0,'u32')),'settings',a,'all_cleanup',a[-5:]+[mapped(f,status,'context_policy')])
 a=f.block('settings',owned);n,p,root,d,q,r,m,writing,fields,meta,resolved,desc,pool=a;fv,rv=borrow(f,fields),borrow(f,resolved,True)
 status=f.call('pc_bedrock_settings_resolve',[fv,n,p,rv],'u32');end_loans(f,fv,rv)
 f.br(eq(f,status,f.c(0,'u32')),'capacity',a,'all_cleanup',a[-5:]+[mapped(f,status,'settings')])
 a=f.block('capacity',owned);n,p,root,d,q,r,m,writing,fields,meta,resolved,desc,pool=a;dv,pv=borrow(f,desc),borrow(f,pool)
 fit=f.both(f.cmp('ge',length(f,d),length(f,dv)),f.cmp('ge',length(f,q),length(f,pv)));fit=f.both(fit,f.cmp('ge',length(f,r),f.c(64)));end_loans(f,dv,pv)
 fit=f.both(f.cmp('ge',length(f,m),f.c(32)),f.either(eq(f,writing,f.c(0,'u32')),fit));f.br(fit,'mode',a,'all_cleanup',a[-5:]+[f.c(SMALL,'u32')])
 a=f.block('mode',owned);f.br(eq(f,a[7],f.c(0,'u32')),'metadata',a,'copy',a)
 a=f.block('copy',owned);n,p,root,d,q,r,m,writing,fields,meta,resolved,desc,pool=a;dv,pv,rv=[borrow(f,x) for x in [desc,pool,resolved]]
 for caller,private in [(d,dv),(q,pv),(r,rv)]:f.op('buffer.copy_range',[caller,private,f.c(0,'usize'),f.c(0,'usize'),f.op('buffer.len',[private],'usize')])
 end_loans(f,dv,pv,rv);f.j('metadata',*a)
 a=f.block('metadata',owned);n,p,root,d,q,r,m,writing,fields,meta,resolved,desc,pool=a;mv=borrow(f,meta)
 values=[f.c(1),load(f,mv,24),load(f,mv,0),load(f,mv,4),f.c(64),f.cast(root,'u64'),f.div(length(f,n),f.c(48)),length(f,p)]
 for i,value in enumerate(values):f.call('_cval_store',[m,f.c(i*4),value,f.c(4)])
 end_loans(f,mv);f.j('all_cleanup',*a[-5:],f.c(0,'u32'))
 a=f.block('all_cleanup',['buffer']*5+['u32']);cleanup(f,a[:-1],a[-1])
 a=f.block('first_cleanup',['buffer']*3+['u32']);cleanup(f,a[:-1],a[-1]);out.append(f.end())
 f=F(EXPORTS[1],t[:-1],'u32',alloc=True);f.ret(f.call('_ba_drive',f.p+[f.c(1,'u32')],'u32'));out.append(f.end())
 f=F(EXPORTS[0],['readbuf','readbuf','u32','mutbuf'],'u32',alloc=True);n,p,root,m=f.p;owners=[]
 for _ in range(3):owner,ok=allocate(f,f.c(0,'usize'));owners.append(owner)
 views=[borrow(f,o,True) for o in owners];status=f.call('_ba_drive',[n,p,root,*views,m,f.c(0,'u32')],'u32');end_loans(f,*views);cleanup(f,owners,status);out.append(f.end())
 return '\n'.join(out)
def digest(raw):return hashlib.sha256(raw).hexdigest()
def compose(source_root=ROOT,wrapper=None):
 root=Path(source_root).resolve(strict=True);records=[];functions=[];visiting=set();visited=set()
 def visit(module):
  if not module or any(not NAME.fullmatch(part) for part in module.split('/')):raise ValueError('invalid source module: '+str(module))
  if module in visiting:raise ValueError('cyclic source composition: '+module)
  if module in visited:return
  if len(visiting)>=32 or len(visited)>=128:raise ValueError('source graph limit')
  visiting.add(module);source,abi=root/(module+'.hia'),root/(module+'.abi.json')
  for path in [source,abi]:
   if path.is_symlink() or path.resolve()!=path or not path.is_relative_to(root):raise ValueError('non-ordinary source input: '+str(path))
  raw,araw=source.read_bytes(),abi.read_bytes();contract=json.loads(araw,object_pairs_hook=strict_object)
  if contract.get('schema')!='pipecat.hia.abi.v1':raise ValueError('unsupported source ABI: '+module)
  deps=contract.get('dependencies',[])
  if not isinstance(deps,list) or len(deps)>32 or any(not isinstance(d,str) for d in deps) or len(set(deps))!=len(deps):raise ValueError('invalid dependencies: '+module)
  for dep in deps:visit(dep)
  items=split_functions(raw,module);records.append(dict(module=module,source_sha256=digest(raw),abi_sha256=digest(araw),functions=[item['name'] for item in items]));functions.extend(items);visiting.remove(module);visited.add(module)
 for module in ['services/completion_request_value','services/bedrock_settings']:visit(module)
 functions.extend(split_functions((wrapper_source() if wrapper is None else wrapper).encode(),'services/bedrock_admission'));by_name={}
 for item in functions:
  if item['name'] in by_name:raise ValueError('duplicate function: '+item['name'])
  by_name[item['name']]=item
 for item in functions:
  for callee in item['calls']:
   if callee not in by_name:raise ValueError('unresolved static call: '+item['name']+' -> '+callee)
 reached=set()
 def reach(name):
  if name not in by_name:raise ValueError('unresolved export: '+name)
  if name in reached:return
  reached.add(name)
  for dep in by_name[name]['calls']:reach(dep)
 for name in EXPORTS:reach(name)
 selected=[item for item in functions if item['name'] in reached];source='hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_admission\n'+''.join(item['source'] for item in selected)
 helpers=['services/generate_bedrock_admission.py','services/generate_completion_request_json.py','protocol/generate_json_normalize.py','protocol/generate_json_number_format.py']
 manifest=dict(schema='pipecat.hia.static-function-composition.v1',exports=EXPORTS,source_inputs=records,
  generator_inputs=[dict(path=name,sha256=digest((root/name).read_bytes())) for name in helpers],
  function_inventory=[{k:item[k] for k in ['name','module','sha256','calls']} for item in functions],
  selected_functions=[item['name'] for item in selected],imported_function_transform='none',complete_union_functions=len(functions),
  selected_function_count=len(selected),assembled_lines=len(source.splitlines()),assembled_bytes=len(source.encode()),source_sha256=digest(source.encode()))
 if len(selected)>128 or len(source.splitlines())>16384 or len(source.encode())>MAX:raise ValueError('unchanged compilation budget exceeded: '+json.dumps({k:manifest[k] for k in ['selected_function_count','assembled_lines','assembled_bytes']}))
 return source,manifest
def main():
 parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--check',action='store_true');a=parser.parse_args();source,manifest=compose()
 abi=dict(schema='pipecat.hia.abi.v1',dependencies=[],borrowed_exports=[dict(name=n,max_extent=MAX) for n in EXPORTS])
 for path,text in [(HERE/'bedrock_admission.hia',source),(HERE/'bedrock_admission.abi.json',json.dumps(abi,indent=2)+'\n'),(HERE/'bedrock_admission.inputs.json',json.dumps(manifest,indent=2)+'\n')]:
  if a.check:
   if not path.is_file() or path.read_text()!=text:raise SystemExit('generated source differs: '+str(path))
  else:path.write_text(text)
if __name__=='__main__':main()
