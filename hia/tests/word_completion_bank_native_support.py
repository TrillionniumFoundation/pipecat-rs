"""Only byte transport and exact-state assertions for the native tracker bank."""
from __future__ import annotations
import struct
from native import Buffer,load_module
from word_completion_native_support import Driver,TRACKER_BYTES,MAP_BYTES,error

BANK,PAIR,MISSING,SMALL,ALLOC,PROFILE=range(0x80001701,0x80001707)
LIMIT=1048576

def u64(raw,at):return struct.unpack_from('<Q',raw,at)[0]
def records(raw):
    at=32;rows=[]
    for _ in range(u64(raw,16)):
        key,tl,ml,mf=struct.unpack_from('<4Q',raw,at)
        rows.append(dict(at=at,key=key,t_used=tl,m_keep=ml,m_full=mf))
        at+=32+tl+ml
    assert at==u64(raw,8)
    return rows

class BankDriver:
    def __init__(self):
        self.lib=load_module('text/word_completion_bank');self.tracker=Driver()
        self.roundtrips=0
    def init(self,capacity=LIMIT,fill=0xa9):
        b=Buffer(capacity,fill=fill)
        assert self.lib.pc_word_completion_bank_init(b.ptr,b.size)==0
        b.assert_canaries();return b
    def put(self,b,key,t,m):
        return self.lib.pc_word_completion_bank_put(b.ptr,b.size,key,t.ptr,t.size,m.ptr,m.size)
    def unpack(self,b,key,tc=TRACKER_BYTES+11,mc=MAP_BYTES+13):
        t=Buffer(tc,fill=0x71);m=Buffer(mc,fill=0x93)
        status=self.lib.pc_word_completion_bank_unpack(b.ptr,b.size,key,t.ptr,t.size,m.ptr,m.size)
        for x in (b,t,m):x.assert_canaries()
        return status,t,m
    def roundtrip(self,b,key,t,m):
        before_t,before_m=t.bytes(),m.bytes();owned=u64(before_m,8)
        assert self.put(b,key,t,m)==0
        assert t.bytes()==before_t and m.bytes()==before_m
        status,nt,nm=self.unpack(b,key)
        assert status==0
        assert nt.bytes()[:TRACKER_BYTES]==before_t[:TRACKER_BYTES]
        assert nm.bytes()[:owned]==before_m[:owned]
        assert nt.bytes()[TRACKER_BYTES:]==b'\x71'*(nt.size-TRACKER_BYTES)
        assert nm.bytes()[owned:]==b'\x93'*(nm.size-owned)
        for x in (b,t,m,nt,nm):x.assert_canaries()
        self.roundtrips+=1
        return nt,nm
    def observe(self,case):
        d=self.tracker;status,t,m,count=d.create(case)
        if status:return dict(**error(status),map_events=count)
        b=self.init();t,m=self.roundtrip(b,5,t,m)
        initial=d.snapshot(t,m);events=[]
        for event in case['events']:
            status,result,_=d.event(t,m,event)
            if status>=0x80000000:result=error(status)
            t,m=self.roundtrip(b,5,t,m)
            events.append(dict(result=result,snapshot=d.snapshot(t,m)))
        return dict(ok=True,initial=initial,events=events,final=d.snapshot(t,m),map_events=count)
