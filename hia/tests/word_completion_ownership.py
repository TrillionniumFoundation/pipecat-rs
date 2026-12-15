"""Test-only real libc allocation faults around one HIA native invocation."""
from __future__ import annotations
import ctypes as C,json,struct
from native import Buffer
from word_completion_native_support import Driver,packet,TRACKER_BYTES,MAP_BYTES,OUTPUT_BYTES,SMALL,ARGUMENT,STATE,STALE,ALLOC

ALLOCATOR_C=r'''
#include <stddef.h>
#include <stdint.h>
extern void *__libc_malloc(size_t);
extern void *__libc_calloc(size_t,size_t);
extern void __libc_free(void *);
static __thread int armed;
static __thread uint64_t fail_at,requests,allocated,freed,dirty,live,peak;
static __thread void *ptrs[8];
static __thread size_t sizes[8];
static void track(void *p,size_t n){
 if(!p)return;
 for(int i=0;i<8;i++)if(!ptrs[i]){ptrs[i]=p;sizes[i]=n;allocated++;live++;if(live>peak)peak=live;return;}
 __builtin_trap();
}
void *malloc(size_t n){if(!armed)return __libc_malloc(n);requests++;if(fail_at&&requests==fail_at)return NULL;void *p=__libc_malloc(n);track(p,n);return p;}
void *calloc(size_t n,size_t s){if(!armed)return __libc_calloc(n,s);requests++;if(fail_at&&requests==fail_at)return NULL;void *p=__libc_calloc(n,s);track(p,n*s);return p;}
void free(void *p){
 if(armed&&p)for(int i=0;i<8;i++)if(ptrs[i]==p){const volatile unsigned char *v=(const volatile unsigned char*)p;
  for(size_t j=0;j<sizes[i];j++)if(v[j]){dirty++;break;}
  ptrs[i]=NULL;sizes[i]=0;freed++;live--;break;}
 __libc_free(p);
}
static void begin(uint64_t fail){for(int i=0;i<8;i++){ptrs[i]=NULL;sizes[i]=0;}fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;}
typedef uint64_t (*F)(uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t);
uint64_t word_completion_fault_call(void *fn,const uint64_t *a,uint64_t fail,uint64_t *stats){
 begin(fail);uint64_t result=((F)fn)(a[0],a[1],a[2],a[3],a[4],a[5],a[6],a[7],a[8],a[9],a[10],a[11]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
uint64_t word_completion_probe_dirty_free(void){
 begin(0);volatile unsigned char *p=(volatile unsigned char*)malloc(17);if(!p)__builtin_trap();p[16]=7;free((void*)p);armed=0;
 return requests==1&&allocated==1&&freed==1&&dirty==1&&live==0;
}
'''

def probe():
    d=Driver();observer=C.CDLL(None);cal=observer.word_completion_probe_dirty_free;cal.restype=C.c_uint64
    assert cal()==1,'dirty-free positive control was not observed'
    call=observer.word_completion_fault_call
    call.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.POINTER(C.c_uint64)];call.restype=C.c_uint64
    observations=[]
    def invoke(name,args,fail,expected,requests,buffers,unchanged):
        before=[b.bytes() for b in buffers];argv=(C.c_uint64*12)(*(args+[0]*(12-len(args))));stats=(C.c_uint64*6)()
        status=call(C.cast(getattr(d.lib,name),C.c_void_p),argv,fail,stats)
        assert status==expected,(name,fail,hex(status),hex(expected))
        assert stats[0]==requests and stats[1]==stats[2] and stats[3]==0 and stats[4]==0 and stats[5]<=3,(name,list(stats))
        for i,b in enumerate(buffers):
            b.assert_canaries()
            if i in unchanged:assert b.bytes()==before[i],(name,fail,i)
        observations.append(dict(name=name,fail=fail,status=status,requests=stats[0],allocated=stats[1],freed=stats[2],live=stats[3],dirty=stats[4],peak=stats[5]))
        return [b.bytes() for b in buffers]
    constructors=[('new',dict(generation=1,tts='<b>hello</b> world',llm='hello world'),0,TRACKER_BYTES,MAP_BYTES),
        ('small-tracker',dict(generation=1,tts='hello'),SMALL,TRACKER_BYTES-1,MAP_BYTES),
        ('small-map',dict(generation=1,tts='hello'),SMALL,TRACKER_BYTES,0),
        ('unaligned',dict(generation=1,tts='hello',llm='different'),0x80000017,TRACKER_BYTES,MAP_BYTES),
        ('invalid-limits',dict(generation=1,tts='',limits=[65536,0,4096,4096,4000000,3]),0x80000010,TRACKER_BYTES,MAP_BYTES)]
    for label,case,expected,tc,mc in constructors:
        for fail in range(4):
            p=Buffer(packet(case));t=Buffer(tc,fill=0x87);m=Buffer(mc,fill=0xa5)
            invoke('pc_word_completion_new',[p.ptr.value,p.size,case['generation'],int(case.get('display') is not None),t.ptr.value,t.size,m.ptr.value,m.size],
                   fail,ALLOC if fail else expected,fail or 3,[p,t,m],{0,1,2} if fail or expected else {0})
    scenarios=[('add','hello world','hello world','hello',False),('add','hello world','hello world','missing',False),
        ('complete','hello world','hello world',None,False),('complete','hello world','hello world','',False),
        ('add','hello world','hello world','hello',True),('add','forty two','$42','forty',False),
        ('add','a b c','a b c','b',False)]
    for op,tts,display,word,forced in scenarios:
        case=dict(generation=19,tts=tts,display=display,llm=display,events=[])
        rc,source_t,source_m,_=d.create(case);assert rc==0
        if forced:assert d.event(source_t,source_m,dict(op='complete',generation=19,overflow=None))[0]<0x80000000
        initial=(source_t.bytes(),source_m.bytes());expected_state=None
        for fail in range(4):
            t,m=map(Buffer,initial);q=Buffer((word or '').encode());o=Buffer(OUTPUT_BYTES+19,fill=0xe7)
            args=[t.ptr.value,t.size,m.ptr.value,m.size,19]+([int(word is not None)] if op=='complete' else [])+[q.ptr.value,q.size,o.ptr.value,o.size]
            if fail==0:
                ct,cm=map(Buffer,initial);ev=dict(op=op,generation=19,**{('word' if op=='add' else 'overflow'):word})
                expected=d.event(ct,cm,ev)[0];expected_state=(ct.bytes(),cm.bytes())
            observed=invoke('pc_word_completion_'+op,args,fail,ALLOC if fail else expected,fail or 3,[t,m,q,o],{0,1,2,3} if fail else {2})
            if not fail:assert observed[:2]==list(expected_state)
        t,m=map(Buffer,initial);q=Buffer((word or '').encode());o=Buffer(0)
        args=[t.ptr.value,t.size,m.ptr.value,m.size,19]+([int(word is not None)] if op=='complete' else [])+[q.ptr.value,q.size,o.ptr.value,0]
        invoke('pc_word_completion_'+op,args,0,SMALL,3,[t,m,q,o],{0,1,2,3})
    rc,t,m,_=d.create(dict(generation=9,tts='hello',events=[]));assert rc==0
    for op in ('add','complete'):
        for generation,raw,expected in [(8,b'\xff'*4097,STALE),(9,b'\xff',0x80000001),(9,b'x'*4097,0x80000014)]:
            q=Buffer(raw);o=Buffer(OUTPUT_BYTES,fill=0xa4)
            args=[t.ptr.value,t.size,m.ptr.value,m.size,generation]+([1] if op=='complete' else [])+[q.ptr.value,q.size,o.ptr.value,o.size]
            invoke('pc_word_completion_'+op,args,1,expected,0,[t,m,q,o],{0,1,2,3})
    for raw,expected in [(b'',ARGUMENT),(packet(dict(generation=1,tts='x',limits=[0,4096,4096,4096,4000000,3])),0x80000011)]:
        p=Buffer(raw);t=Buffer(TRACKER_BYTES,fill=0xaa);m=Buffer(MAP_BYTES,fill=0x99)
        invoke('pc_word_completion_new',[p.ptr.value,p.size,1,0,t.ptr.value,t.size,m.ptr.value,m.size],1,expected,0,[p,t,m],{0,1,2})
    print(json.dumps(dict(status='PASS',calls=len(observations),faults=sum(r['fail']!=0 and r['requests']!=0 for r in observations),
        admission_refusals=sum(r['requests']==0 for r in observations),dirty_frees=sum(r['dirty'] for r in observations),
        observations_sha256=__import__('hashlib').sha256(json.dumps(observations,sort_keys=True).encode()).hexdigest())),flush=True)

if __name__=='__main__':probe()
