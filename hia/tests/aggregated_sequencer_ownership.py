"""Real libc fault injection around native calls; no sequencing implementation."""
from __future__ import annotations
import ctypes as C,hashlib,json,struct
from native import Buffer
from aggregated_sequencer_wire import Driver,L,MAX,FILL,packet,u64
import aggregated_sequencer_cases as corpus

ALLOCATOR_C=r'''
#include <stddef.h>
#include <stdint.h>
extern void *__libc_malloc(size_t);
extern void *__libc_calloc(size_t,size_t);
extern void __libc_free(void *);
static __thread int armed;
static __thread uint64_t fail_at,requests,allocated,freed,dirty,live,peak;
static __thread void *ptrs[64];
static __thread size_t sizes[64];
static void track(void *p,size_t n){
 if(!p)return;
 for(int i=0;i<64;i++)if(!ptrs[i]){ptrs[i]=p;sizes[i]=n;allocated++;live++;if(live>peak)peak=live;return;}
 __builtin_trap();
}
void *malloc(size_t n){if(!armed)return __libc_malloc(n);requests++;if(fail_at&&requests==fail_at)return NULL;void *p=__libc_malloc(n);track(p,n);return p;}
void *calloc(size_t n,size_t s){if(!armed)return __libc_calloc(n,s);requests++;if(fail_at&&requests==fail_at)return NULL;void *p=__libc_calloc(n,s);track(p,n*s);return p;}
void free(void *p){
 if(armed&&p)for(int i=0;i<64;i++)if(ptrs[i]==p){const volatile unsigned char *v=(const volatile unsigned char*)p;
  for(size_t j=0;j<sizes[i];j++)if(v[j]){dirty++;break;}
  ptrs[i]=NULL;sizes[i]=0;freed++;live--;break;}
 __libc_free(p);
}
static void begin(uint64_t fail){for(int i=0;i<64;i++){ptrs[i]=NULL;sizes[i]=0;}fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;}
typedef uint64_t (*F4)(uint64_t,uint64_t,uint64_t,uint64_t);
typedef uint64_t (*F8)(uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t);
typedef uint64_t (*F14)(uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t);
uint64_t aggregate_sequencer_fault(void *fn,const uint64_t *a,uint64_t argc,uint64_t fail,uint64_t *stats){
 begin(fail);uint64_t result;
 if(argc==4)result=((F4)fn)(a[0],a[1],a[2],a[3]);
 else if(argc==8)result=((F8)fn)(a[0],a[1],a[2],a[3],a[4],a[5],a[6],a[7]);
 else if(argc==14)result=((F14)fn)(a[0],a[1],a[2],a[3],a[4],a[5],a[6],a[7],a[8],a[9],a[10],a[11],a[12],a[13]);
 else __builtin_trap();
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
uint64_t aggregate_sequencer_probe_dirty_free(void){
 begin(0);volatile unsigned char *p=(volatile unsigned char*)malloc(17);if(!p)__builtin_trap();p[16]=7;free((void*)p);armed=0;
 return requests==1&&allocated==1&&freed==1&&dirty==1&&live==0;
}
'''

def probe():
    d=Driver();observer=C.CDLL(None);positive=observer.aggregate_sequencer_probe_dirty_free;positive.restype=C.c_uint64
    assert positive()==1,'dirty-free positive control failed'
    call=observer.aggregate_sequencer_fault
    call.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];call.restype=C.c_uint64
    paths=[]
    def add(label,name,raw,status=0):paths.append((label,name,raw,status))
    for label,status,capacities in [('new',0,(256,32)),('new-small',L.ERRORS['SMALL'],(255,32))]:
        add(label,'new',[packet(corpus.spec()),d.identity().bytes()]+[bytes([FILL])*n for n in capacities],status)
    bad=corpus.spec();bad['limits'][0]=0
    add('invalid-limits','new',[packet(bad),d.identity().bytes(),bytes([FILL])*256,bytes([FILL])*32],L.ERRORS['INVALID_LIMITS'])
    exhausted=bytearray(d.identity().bytes());struct.pack_into('<Q',exhausted,24,2**64-1)
    add('owner-exhausted','new',[packet(corpus.spec()),bytes(exhausted),bytes([FILL])*256,bytes([FILL])*32],L.ERRORS['IDENTITY_EXHAUSTED'])
    scenarios=[
      ('open',[],corpus.opened(),0),
      ('spoken',[corpus.opened()],corpus.spoken('hello world'),0),
      ('unaligned',[corpus.opened()],corpus.spoken('hello',llm='unrelated'),L.ERRORS['UNALIGNED_LLM']),
      ('second-spoken',[corpus.opened(),corpus.spoken('hello')],corpus.spoken('world'),0),
      ('skipped-now',[corpus.opened()],corpus.skipped('visible',raw='<b>visible</b>',destination='out'),0),
      ('skipped-blocked',[corpus.opened(),corpus.spoken('hello')],corpus.skipped('secret'),0),
      ('word',[corpus.opened(),corpus.spoken('hello world')],corpus.word('hello',spaces=True),0),
      ('unmatched',[corpus.opened(),corpus.spoken('hello')],corpus.word('unknown'),0),
      ('unmatched-empty',[corpus.opened()],corpus.word('unknown'),0),
      ('overflow',[corpus.opened()]+[corpus.spoken(x) for x in ('11','22','33','44')],corpus.word('11223344'),0),
      ('close',[corpus.opened(),corpus.spoken('hello'),corpus.skipped('gap'),corpus.spoken('world')],corpus.close(),0),
      ('blocked-close',[corpus.opened(),corpus.opened('b'),corpus.spoken('a'),corpus.spoken('b','b'),corpus.skipped('gap','b')],corpus.close('b'),0),
      ('interrupt',[corpus.opened(),corpus.spoken('hello'),corpus.skipped('gap')],corpus.op('interrupt'),0),
      ('closed',[corpus.opened(),corpus.close()],corpus.word('hello'),L.ERRORS['CONTEXT_CLOSED']),
      ('stale',[corpus.opened(),corpus.op('interrupt')],corpus.spoken('hello'),L.ERRORS['STALE_GENERATION'])]
    for label,prior,event,status in scenarios:
        d.owners.clear();d.handles.clear();identity=d.identity();rc,state=d.create(corpus.spec(),identity);assert rc==0
        for e in prior:assert d.step(state,identity,e)[0]==0
        raw=[b.bytes() for b in state]+[identity.bytes(),packet(None,event,d.handles.get(event.get('context')))]
        add(label,'step',raw+[bytes([FILL])*4096,bytes([FILL])*8192,bytes([FILL])*64],status)
        if label=='word':
            add('small-outputs','step',raw+[b'',b'',b''],L.ERRORS['SMALL'])
            add('snapshot','snapshot',raw[:3]+[bytes([FILL])*128])
            add('small-snapshot','snapshot',raw[:3]+[bytes([FILL])*127],L.ERRORS['SMALL'])
            add('clear','clear',raw[:2])
        if label=='open':add('empty-snapshot','snapshot',raw[:3]+[bytes([FILL])*128])
    observations=[]
    for label,name,raw,expected in paths:
        direct=getattr(d.lib,'pc_aggregated_sequencer_'+name);fn=C.cast(direct,C.c_void_p)
        reference=[Buffer(x) for x in raw];args=[v for b in reference for v in (b.ptr,b.size)]
        assert direct(*args)==expected,(label,'baseline status')
        expected_bytes=[b.bytes() for b in reference]
        def invoke(failure):
            buffers=[Buffer(x) for x in raw];values=[v for b in buffers for v in (b.ptr.value,b.size)]
            argv=(C.c_uint64*14)(*(values+[0]*(14-len(values))));stats=(C.c_uint64*6)()
            rc=call(fn,argv,len(values),failure,stats)
            assert stats[1]==stats[2] and stats[3]==stats[4]==0 and stats[5]<=12,(label,failure,hex(rc),list(stats))
            if failure and stats[0]:
                assert rc==L.ERRORS['ALLOC'],(label,failure,hex(rc),list(stats))
                assert [b.bytes() for b in buffers]==raw,(label,failure,'publication on allocation failure')
                assert stats[0]==failure
            else:
                assert rc==expected and [b.bytes() for b in buffers]==expected_bytes,(label,'instrumented native mismatch')
            for b in buffers:b.assert_canaries()
            observations.append(dict(label=label,failure=failure,status=rc,stats=list(stats)))
            return stats[0]
        requests=invoke(0)
        for failure in range(1,requests+1):invoke(failure)
        if not requests:invoke(1)
    print(json.dumps(dict(status='PASS',positive_control=True,paths=len(paths),calls=len(observations),
        faults=sum(x['failure']!=0 and x['stats'][0]!=0 for x in observations),maximum_live=max(x['stats'][5] for x in observations),
        noallocation_calls=sum(x['stats'][0]==0 for x in observations),live_owners=0,dirty_frees=0,
        observations_sha256=hashlib.sha256(json.dumps(observations,sort_keys=True).encode()).hexdigest())),flush=True)

if __name__=='__main__':probe()
