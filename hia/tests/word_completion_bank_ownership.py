"""Actual libc faults around the native bank, never a hosted bank implementation."""
from __future__ import annotations
import ctypes as C,hashlib,json,struct
from native import Buffer
from word_completion_native_support import TRACKER_BYTES,MAP_BYTES
from word_completion_bank_native_support import BankDriver,BANK,PAIR,MISSING,SMALL,ALLOC,PROFILE,u64,records

def probe():
    d=BankDriver();observer=C.CDLL(None)
    calibration=observer.word_completion_probe_dirty_free;calibration.restype=C.c_uint64
    assert calibration()==1,'dirty-free positive control failed'
    call=observer.word_completion_fault_call
    call.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.POINTER(C.c_uint64)];call.restype=C.c_uint64
    rc,t,m,_=d.tracker.create(dict(generation=9,tts='hello world',llm='hello world',events=[]));assert rc==0
    assert d.tracker.event(t,m,dict(op='add',generation=9,word='hello'))[0]<0x80000000
    state=(t.bytes(),m.bytes());base=d.init()
    for key in (1,2,3):assert d.put(base,key,t,m)==0
    baseline=base.bytes();observations=[]
    def invoke(name,args,buffers,expected,fail,requests,unchanged):
        before=[b.bytes() for b in buffers];argv=(C.c_uint64*12)(*(args+[0]*(12-len(args))));stats=(C.c_uint64*6)()
        value=call(C.cast(getattr(d.lib,'pc_word_completion_bank_'+name),C.c_void_p),argv,fail,stats)
        assert value==expected,(name,fail,hex(value),hex(expected))
        assert stats[0]==requests and stats[1]==stats[2] and stats[3]==0 and stats[4]==0 and stats[5]<=2,(name,list(stats))
        for i,b in enumerate(buffers):
            b.assert_canaries()
            if i in unchanged:assert b.bytes()==before[i],(name,fail,i)
        observations.append(dict(name=name,fail=fail,status=value,requests=stats[0],allocated=stats[1],freed=stats[2],live=stats[3],dirty=stats[4],peak=stats[5]))
        return value
    def flat(*buffers):return [x for b in buffers for x in (b.ptr.value,b.size)]
    for scenario in ('validate','used','replace','insert','unpack','remove','smallput','smallunpack','missing','badpair','badstored'):
        for fail in range(3):
            b=Buffer(baseline);t,m=map(Buffer,state);ot=Buffer(TRACKER_BYTES,fill=0x78);om=Buffer(MAP_BYTES,fill=0x79)
            buffers=[b,t,m,ot,om];unchanged=set(range(5));expected=0
            if scenario in ('validate','used'):
                name=scenario;args=flat(b);expected=0 if scenario=='validate' else u64(baseline,8)
            elif scenario in ('replace','insert','smallput','badpair'):
                name='put';key=2 if scenario=='replace' else 4
                if scenario=='smallput':
                    b=Buffer(baseline[:u64(baseline,8)]);buffers[0]=b;expected=SMALL
                if scenario=='badpair':
                    changed=bytearray(state[0]);changed[TRACKER_BYTES-1]=7;t=Buffer(changed);buffers[1]=t;expected=PAIR
                args=flat(b)+[key]+flat(t,m)
                if not expected and not fail:unchanged.remove(0)
            elif scenario in ('unpack','smallunpack'):
                name='unpack'
                if scenario=='smallunpack':
                    ot=Buffer(TRACKER_BYTES-1,fill=0x78);buffers[3]=ot;expected=SMALL
                args=flat(b)+[2]+flat(ot,om)
                if not expected and not fail:unchanged-={3,4}
            elif scenario in ('remove','missing'):
                name='remove';args=flat(b)+[99 if scenario=='missing' else 2]
                if scenario=='missing':expected=MISSING
                elif not fail:unchanged.remove(0)
            else:
                name='validate';changed=bytearray(baseline);last=records(changed)[-1]
                struct.pack_into('<Q',changed,last['at']+32+24,2)
                b=Buffer(changed);buffers[0]=b;args=flat(b);expected=PAIR
            invoke(name,args,buffers,ALLOC if fail else expected,fail,fail or 2,unchanged)
            if scenario=='unpack' and not fail:
                assert ot.bytes()==state[0][:TRACKER_BYTES]
                assert om.bytes()[:u64(state[1],8)]==state[1][:u64(state[1],8)]
    # Cancellation and initial insertion have no temporary owner to fail.
    for scenario in ('emptyvalidate','emptyused','emptyclear','firstput','missingempty','badbank','shortinit','clear'):
        b=d.init();t,m=map(Buffer,state);buffers=[b,t,m];unchanged={0,1,2}
        if scenario=='emptyvalidate':name='validate';args=flat(b);expected=0
        elif scenario=='emptyused':name='used';args=flat(b);expected=32
        elif scenario=='emptyclear':name='clear';args=flat(b);expected=0;unchanged.remove(0)
        elif scenario=='firstput':name='put';args=flat(b)+[7]+flat(t,m);expected=0;unchanged.remove(0)
        elif scenario=='missingempty':name='remove';args=flat(b)+[7];expected=MISSING
        elif scenario=='badbank':
            b=Buffer(32,fill=0xf1);buffers[0]=b;name='validate';args=flat(b);expected=BANK
        elif scenario=='shortinit':
            b=Buffer(31,fill=0xf2);buffers[0]=b;name='init';args=flat(b);expected=SMALL
        else:
            b=Buffer(baseline);buffers[0]=b;name='clear';args=flat(b);expected=0;unchanged.remove(0)
        invoke(name,args,buffers,expected,1,0,unchanged)
        if scenario=='clear':assert b.bytes()[:u64(baseline,8)]==bytes(u64(baseline,8))
    print(json.dumps(dict(status='PASS',calls=len(observations),
        faults=sum(x['fail']!=0 and x['requests']!=0 for x in observations),
        noallocation_calls=sum(x['requests']==0 for x in observations),
        dirty_frees=sum(x['dirty'] for x in observations),
        observations_sha256=hashlib.sha256(json.dumps(observations,sort_keys=True).encode()).hexdigest())),flush=True)

if __name__=='__main__':probe()
