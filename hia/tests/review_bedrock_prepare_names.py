#!/usr/bin/env python3
"""Independent native differential review of the two prepare-only classifiers.

This copies actual old/new HIA operations into a small test module, changing only
the test symbol declarations. It does not author a classifier or replace a
production function. Invalid-span calls run
in forked children, because the original internal contract traps on such spans.
"""
from __future__ import annotations
import argparse,ctypes as C,hashlib,json,os,re,resource,signal,subprocess,sys,time
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(HERE));sys.path.insert(0,str(ROOT/'hia/services'));sys.path.insert(0,str(ROOT/'hia/protocol'))
from native import Buffer
from generate_json_number_format import F
import generate_context_value as context_author
import generate_completion_request_value as request_author
U64_MAX=(1<<64)-1

def progress(phase,started,**details):
    print(json.dumps(dict(classifier_review_phase=phase,elapsed_seconds=time.monotonic()-started,
                          **details),sort_keys=True),file=sys.stderr,flush=True)

def digest(data):return hashlib.sha256(data).hexdigest()
def functions(raw):
    text=raw.decode();rows=re.findall(r'^fn (\w+)\([^\n]*\n.*?^end\n',text,re.M|re.S)
    bodies=re.findall(r'^fn \w+\([^\n]*\n.*?^end\n',text,re.M|re.S)
    if len(rows)!=len(set(rows)) or len(rows)!=sum(line.startswith('fn ') for line in text.splitlines()):
        raise ValueError('ambiguous independent function inventory')
    return dict(zip(rows,bodies,strict=True))
def renamed(body,name):return re.sub(r'^fn \w+\(', 'fn '+name+'(',body,count=1)
def wrapper(name,target):
    f=F(name,['readbuf','u64','u64','mutbuf'],'u32');p,at,size,out=f.p
    capacity=f.op('buffer.len',[out],'usize')
    f.br(f.cmp('ge',capacity,f.c(8,'usize')),'read',f.p,'small',[])
    p,at,size,out=f.block('read',['readbuf','u64','u64','mutbuf']);value=f.call(target,[p,at,size])
    for i in range(8):f.op('buffer.store',[out,f.c(i,'usize'),f.cast(f.shr(value,f.c(i*8)),'u8')])
    f.ret(f.c(0,'u32'));f.block('small');f.ret(f.c(0x80000002,'u32'));return f.end()

def stage(directory,replacement):
    inputs={};selected={};names={}
    paths={'context_old':ROOT/'hia/services/context_value.hia',
           'request_old':ROOT/'hia/services/completion_request_value.hia',
           'replacement':replacement,'value_forest':ROOT/'hia/protocol/value_forest.hia'}
    parsed={}
    for label,path in paths.items():
        raw=path.read_bytes();inputs[str(path)]=digest(raw);parsed[label]=functions(raw)
    out=['hia-asm.v1 hepta.hia.program.v8 independent_prepare_names\n']
    out.append(parsed['value_forest']['_vf_load']);exports=[]
    for family,prefix,author in [('context','_cval_name',context_author),('request','_rq_name',request_author)]:
        table=author.NAMES
        if table!=sorted(set(table)) or any(not name.isascii() for name in table) or author.IDS!={v:i for i,v in enumerate(table)}:
            raise ValueError('original ASCII name/ordinal contract changed')
        names[family]=table
        for variant,label in [('original',family+'_old'),('compact','replacement')]:
            body=parsed[label][prefix];target='_review_'+family+'_'+variant;name='pc_review_'+family+'_'+variant
            calls=re.findall(r'"function":"([^"\\]+)"',body)
            if calls and set(calls)!={'_vf_load'}:raise ValueError('unexpected classifier dependency')
            selected[family+'/'+variant]=dict(source=str(paths[label]),sha256=digest(body.encode()),calls=calls)
            out.append(renamed(body,target));out.append(wrapper(name,target));exports.append(name)
    for path in [Path(context_author.__file__),Path(request_author.__file__),
                 ROOT/'hia/protocol/generate_json_number_format.py',HERE/'native.py',
                 ROOT/'hia/tools/build.py',ROOT/'hia/toolchain.lock.json',Path(__file__)]:
        inputs[str(path)]=digest(path.read_bytes())
    source='\n'.join(out);relative='review/prepare_names';path=directory/'source'/f'{relative}.hia'
    path.parent.mkdir(parents=True);path.write_text(source)
    abi={'schema':'pipecat.hia.abi.v1','borrowed_exports':[{'name':name,'max_extent':1<<20} for name in exports]}
    path.with_suffix('.abi.json').write_text(json.dumps(abi,indent=2)+'\n')
    if len(source.encode())>1048576 or len(source.splitlines())>16384:raise ValueError('independent review unit exceeds original parse gate')
    return path,relative,inputs,selected,names

def bind(output,module,source):
    stem=output/module;receipt=json.loads(stem.with_suffix('.build.json').read_text());artifact=stem.with_suffix('.so')
    assert receipt['status']=='NATIVE_EMITTED' and receipt['source_sha256']==digest(source.read_bytes())
    assert receipt['abi_sha256']==digest(source.with_suffix('.abi.json').read_bytes())
    assert receipt['assembled_source_sha256']==digest(source.read_bytes())
    assert receipt['artifacts']['shared']['artifact_sha256']==digest(artifact.read_bytes())
    claims=receipt['artifacts']['shared']['claims'];assert claims['direct_machine_code']
    assert not any(claims[n] for n in ['fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used'])
    library=C.CDLL(str(artifact))
    for family in ['context','request']:
        for variant in ['original','compact']:
            fn=getattr(library,'pc_review_'+family+'_'+variant)
            fn.argtypes=[C.c_void_p,C.c_uint64,C.c_uint64,C.c_uint64,C.c_void_p,C.c_uint64];fn.restype=C.c_uint64
    return library,receipt

def compare(library,names,progress_callback=None):
    sha=hashlib.sha256();count=0
    def observe(family,data,at,size,expected,misalign=0):
        nonlocal count
        source=Buffer(b'\xa1'*misalign+data+b'\xa2'*misalign);before=source.bytes();values=[]
        for variant in ['original','compact']:
            out=Buffer(19+misalign,fill=0x93);fn=getattr(library,'pc_review_'+family+'_'+variant)
            status=fn(C.c_void_p(source.ptr.value+misalign),len(data),at,size,C.c_void_p(out.ptr.value+misalign),8)
            assert status==0,(family,variant,at,size,status)
            value=int.from_bytes(out.bytes()[misalign:misalign+8],'little');values.append(value)
            assert out.bytes()[:misalign]==b'\x93'*misalign and out.bytes()[misalign+8:]==b'\x93'*11
            out.assert_canaries()
        assert values==[expected,expected],(family,data[at:at+size],at,size,values,expected)
        assert source.bytes()==before;source.assert_canaries();count+=1
        row=[family,digest(data),at,size,expected,values,misalign]
        raw=json.dumps(row,separators=(',',':')).encode();sha.update(len(raw).to_bytes(8,'little'));sha.update(raw)
    for family,table in names.items():
        encoded={name.encode():i for i,name in enumerate(table)}
        for name,index in encoded.items():
            for offset in range(17):observe(family,b'\x00'*offset+name+b'\xffz',offset,len(name),index,offset%3)
            for i in range(len(name)):
                for byte in range(256):
                    value=name[:i]+bytes([byte])+name[i+1:]
                    observe(family,b'\x81'+value+b'\x82',1,len(value),encoded.get(value,U64_MAX),i%2)
            for value in [b'',name+b'\x00',b'\x00'+name,name.upper(),name[:-1],name[1:],name*2]:
                observe(family,value,0,len(value),encoded.get(value,U64_MAX))
        for size in [0,1,max(map(len,encoded))+1,U64_MAX]:
            if size not in {len(v) for v in encoded}:observe(family,b'',U64_MAX,size,U64_MAX)
        last=next(iter(encoded));data=bytes((1<<20)-len(last))+last
        observe(family,data,len(data)-len(last),len(last),encoded[last],1)
        if progress_callback:progress_callback('semantic_family_complete',family=family,cases=count)
    return dict(cases=count,native_calls=2*count,observations_sha256=sha.hexdigest())

def traps(library,names,progress_callback=None):
    count=0;sha=hashlib.sha256()
    # RLIMIT_CORE alone does not suppress a piped Linux crash collector. Disable
    # dumping only in each expected-crash child; retain the actual SIGABRT test.
    # https://man7.org/linux/man-pages/man5/core.5.html
    # https://man7.org/linux/man-pages/man2/PR_SET_DUMPABLE.2const.html
    prctl=C.CDLL(None,use_errno=True).prctl
    prctl.argtypes=[C.c_int,C.c_ulong,C.c_ulong,C.c_ulong,C.c_ulong];prctl.restype=C.c_int
    parent_dumpable=prctl(3,0,0,0,0)
    if parent_dumpable<0:raise OSError(C.get_errno(),'PR_GET_DUMPABLE failed')
    for family,table in names.items():
        for size in sorted({len(s) for s in table}):
            for data,at in [(bytes(size-1),0),(b'z'*(size+2),3),(b'x'*size,U64_MAX)]:
                for variant in ['original','compact']:
                    source,out=Buffer(data),Buffer(8);fn=getattr(library,'pc_review_'+family+'_'+variant)
                    child=os.fork()
                    if child==0:
                        resource.setrlimit(resource.RLIMIT_CORE,(0,0));signal.signal(signal.SIGABRT,signal.SIG_DFL)
                        if prctl(4,0,0,0,0)!=0 or prctl(3,0,0,0,0)!=0:os._exit(43)
                        fd=os.open(os.devnull,os.O_WRONLY);os.dup2(fd,2);os.close(fd)
                        fn(source.ptr,source.size,at,size,out.ptr,8);os._exit(42)
                    _,status=os.waitpid(child,0)
                    if not os.WIFSIGNALED(status) or os.WTERMSIG(status)!=signal.SIGABRT:
                        raise AssertionError(('invalid span trap changed',family,variant,size,at,status))
                    source.assert_canaries();out.assert_canaries();count+=1
                    sha.update(json.dumps([family,variant,size,at,digest(data),os.WTERMSIG(status)],separators=(',',':')).encode())
        if progress_callback:progress_callback('trap_family_complete',family=family,calls=count)
    if prctl(3,0,0,0,0)!=parent_dumpable:raise AssertionError('parent dump policy changed')
    return dict(calls=count,signal='SIGABRT',observations_sha256=sha.hexdigest(),
                non_dumpable_children=count,parent_dump_policy_unchanged=True)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--hepta',type=Path,required=True)
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--report',type=Path,required=True)
    p.add_argument('--replacement',type=Path,default=ROOT/'hia/services/bedrock_prepare.hia')
    a=p.parse_args();directory=a.output.absolute()
    if directory.exists() or a.report.exists():p.error('output directory and report must be new')
    directory.mkdir(parents=True);started=time.monotonic()
    timings={};phase_started=started
    progress('staging',started)
    source,module,inputs,selected,names=stage(directory,a.replacement.resolve(strict=True))
    timings['stage_seconds']=time.monotonic()-phase_started;phase_started=time.monotonic()
    command=[sys.executable,'-I','-B',str(ROOT/'hia/tools/build.py'),'--hepta',str(a.hepta.resolve(strict=True)),
             '--source-root',str(directory/'source'),'--module',module,'--kind','shared','--output',str(directory/'native'),'--jobs','1']
    progress('native_build',started)
    result=subprocess.run(command,capture_output=True,text=True,timeout=180)
    (directory/'build.stdout.log').write_text(result.stdout);(directory/'build.stderr.log').write_text(result.stderr)
    if result.returncode:raise ValueError(result.stdout+result.stderr)
    library,receipt=bind(directory/'native',module,source)
    timings['build_seconds']=time.monotonic()-phase_started;phase_started=time.monotonic()
    progress('semantic_comparison',started)
    callback=lambda phase,**details:progress(phase,started,**details)
    cases=compare(library,names,callback)
    timings['semantic_seconds']=time.monotonic()-phase_started;phase_started=time.monotonic()
    progress('invalid_span_traps',started)
    bad=traps(library,names,callback)
    timings['trap_seconds']=time.monotonic()-phase_started
    for path,expected in inputs.items():
        if digest(Path(path).read_bytes())!=expected:raise ValueError('review input changed while executing: '+path)
    report=dict(schema='pipecat.hia.bedrock-prepare-name-review.v1',status='PASS',
        sources=inputs,selected_functions=selected,original_names=names,native_receipt=receipt,
        semantic_cases=cases,invalid_span_controls=bad,phase_timings=timings,elapsed_seconds=time.monotonic()-started,
        classifier_authored_in_review=False,production_sources_modified=False,
        original_function_operations_preserved=True,test_only_symbol_renaming=True,
        whole_prepare_claim=False,hosted_build_driver=True,self_hosted=False)
    a.report.parent.mkdir(parents=True,exist_ok=True);a.report.write_text(json.dumps(report,sort_keys=True,indent=2)+'\n')
    print(json.dumps({k:report[k] for k in ['status','semantic_cases','invalid_span_controls','elapsed_seconds']},sort_keys=True),flush=True)

if __name__=='__main__':main()
