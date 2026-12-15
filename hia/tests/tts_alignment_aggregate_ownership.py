"""Real native allocation faults; the observer contains no alignment logic."""
from __future__ import annotations
import ctypes as C,hashlib,json
from native import Buffer
from tts_alignment_aggregate_wire import Driver,MAX,FILL,L,packet,u64
from tts_alignment_aggregate_cases import DEFAULT,register,word,start,finish,skip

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
typedef uint64_t (*F8)(uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t);
typedef uint64_t (*F10)(uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t);
typedef uint64_t (*F16)(uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,uint64_t);
uint64_t tts_aggregate_fault(void *fn,const uint64_t *a,uint64_t argc,uint64_t fail,uint64_t *stats){
 begin(fail);uint64_t result;
 if(argc==8)result=((F8)fn)(a[0],a[1],a[2],a[3],a[4],a[5],a[6],a[7]);
 else if(argc==10)result=((F10)fn)(a[0],a[1],a[2],a[3],a[4],a[5],a[6],a[7],a[8],a[9]);
 else if(argc==16)result=((F16)fn)(a[0],a[1],a[2],a[3],a[4],a[5],a[6],a[7],a[8],a[9],a[10],a[11],a[12],a[13],a[14],a[15]);
 else __builtin_trap();
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
uint64_t tts_aggregate_probe_dirty_free(void){
 begin(0);volatile unsigned char *p=(volatile unsigned char*)malloc(17);if(!p)__builtin_trap();p[16]=7;free((void*)p);armed=0;
 return requests==1&&allocated==1&&freed==1&&dirty==1&&live==0;
}
'''

def probe():
    d=Driver();observer=C.CDLL(None);positive=observer.tts_aggregate_probe_dirty_free;positive.restype=C.c_uint64
    assert positive()==1,'dirty-free positive control failed'
    call=observer.tts_aggregate_fault
    call.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];call.restype=C.c_uint64
    def case(**extra):
        return dict(dict(generation=9,append=True,reporting='words',language=None,context_id='ctx',max_anchors=256,limits=list(DEFAULT),events=[]),**extra)
    paths=[]
    for label,config in [('new',case()),('language',case(language='x'*65)),('limits',case(limits=[0]+DEFAULT[1:]))]:
        paths.append((label,'new',[packet(config),d.identity().bytes()]+[bytes([FILL])*4096]*3))
    scenarios=[('register',[],register('hello')),('second',[register('hello')],register('world')),
      ('early',[register('hello')],word('hello')),('cached-start',[register('hello world'),word('hello'),word('world')],start()),
      ('active-word',[register('hello world'),start()],word('hello')),
      ('replay',[start(),word('hello')],register('hello')),
      ('finish',[register('hello'),skip(' gap'),register('world'),start()],finish()),
      ('no-audio-finish',[register('hello'),word('hello')],finish()),
      ('unaligned',[],register('hello','hello','unrelated')),
      ('invalid-time',[register('a')],word('a',raw=0x7ff8000000000001)),
      ('cancel',[register('hello'),word('hello')],dict(op='cancel'))]
    for label,prior,event in scenarios:
        config=case();rc,state=d.create(config);assert rc==0
        for item in prior:assert d.step(state,config,item)[0]==0
        raw=[b.bytes() for b in state]
        paths.append((label,'step',raw+[packet(config,event)]+[bytes([FILL])*4096]*3))
        if label=='cached-start':paths.append(('small-outputs','step',raw+[packet(config,event)]+[b'']*3))
    config=case(max_anchors=1);rc,state=d.create(config);assert rc==0
    for item in [register('a'),register('b')]:assert d.step(state,config,item)[0]==0
    paths.append(('partial-mapper-error','step',[b.bytes() for b in state]+[packet(config,start())]+[bytes([FILL])*4096]*3))
    for label,name in [('snapshot','snapshot'),('clear','clear')]:
        paths.append((label,name,[b.bytes() for b in state]+([bytes([FILL])*192] if name=='snapshot' else [])))
    observations=[]
    for label,name,raw in paths:
        fn=C.cast(getattr(d.lib,'pc_tts_alignment_aggregate_'+name),C.c_void_p)
        def invoke(failure):
            buffers=[Buffer(x) for x in raw];values=[v for b in buffers for v in (b.ptr.value,b.size)]
            argv=(C.c_uint64*16)(*(values+[0]*(16-len(values))));stats=(C.c_uint64*6)()
            rc=call(fn,argv,len(values),failure,stats)
            assert stats[1]==stats[2] and stats[3]==stats[4]==0 and stats[5]<=16,(label,failure,hex(rc),list(stats))
            if failure:
                assert rc==L.ERRORS['ALLOC'],(label,failure,hex(rc),list(stats))
                assert [b.bytes() for b in buffers]==raw,(label,failure,'publication on allocation failure')
                assert stats[0]==failure
            for b in buffers:b.assert_canaries()
            observations.append(dict(label=label,failure=failure,status=rc,stats=list(stats)))
            return stats[0]
        requests=invoke(0)
        for failure in range(1,requests+1):invoke(failure)
    print(json.dumps(dict(status='PASS',positive_control=True,paths=len(paths),calls=len(observations),
        faults=sum(x['failure']!=0 for x in observations),maximum_live=max(x['stats'][5] for x in observations),
        live_owners=0,dirty_frees=0,observations_sha256=hashlib.sha256(json.dumps(observations,sort_keys=True).encode()).hexdigest())),flush=True)

if __name__=='__main__':probe()
