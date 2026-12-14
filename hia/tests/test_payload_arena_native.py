"""Native payload ownership and an independent immutable-object reference model."""
from __future__ import annotations
import ctypes as C
import fcntl
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import unittest

from native import Buffer, load_module

MAX = (1 << 64) - 1
INVALID, CAPACITY, FULL, STALE, NOREF, BUSY, FORMAT, EXHAUSTED, STATE = range(0x80000001, 0x8000000A)

def packet(values):
    values = list(values)
    return struct.pack("<16Q", *(values + [0] * (16-len(values))))

def unpack(buffer):
    return struct.unpack("<" + str(buffer.size//8) + "Q", buffer.bytes())

def admission(data, *, profile=1, kind=0, frame_id=0, offset=0, size=None, args=(0,0,0)):
    return [1,0,0,0,profile,kind,frame_id,offset,len(data)-offset if size is None else size,*args]

class Arena:
    calls = 0
    copies = 0
    def __init__(self, library, slots=3, capacity=128, leases=5, ids=None):
        self.lib = library
        self.slots, self.capacity, self.leases = slots, capacity, leases
        self.ids = ids if ids is not None else Buffer(16)
        self.state = Buffer(library.pc_payload_state_bytes(slots,leases))
        self.data = Buffer(library.pc_payload_storage_bytes(slots,capacity),fill=0xA5)
        if ids is None:
            assert library.pc_payload_ids_init(self.ids.ptr,self.ids.size) == 0
        assert library.pc_payload_arena_init(self.ids.ptr,self.ids.size,self.state.ptr,self.state.size,
                                             self.data.ptr,self.data.size,slots,capacity,leases) == 0
        self.check()

    def check(self):
        for value in (self.ids,self.state,self.data):
            value.assert_canaries()

    def snapshot(self):
        return self.ids.bytes(),self.state.bytes(),self.data.bytes()

    def step(self, values, source=b"", *, expected=0, out_size=256, request_size=None):
        request = Buffer(packet(values))
        src = Buffer(source)
        output = Buffer(out_size,fill=0xCC)
        before = self.snapshot()
        request_before, source_before, output_before = request.bytes(),src.bytes(),output.bytes()
        status = self.lib.pc_payload_step(request.ptr,request.size if request_size is None else request_size,
            src.ptr,src.size,self.ids.ptr,self.ids.size,self.state.ptr,self.state.size,
            self.data.ptr,self.data.size,output.ptr,output.size)
        Arena.calls += 1
        self.check()
        for value in (request,src,output):value.assert_canaries()
        assert request.bytes() == request_before and src.bytes() == source_before
        if status:
            assert self.snapshot() == before, ("failed operation mutated owner",status,values)
            assert output.bytes() == output_before, ("failed operation mutated output",status,values)
        if expected is not None:
            assert status == expected, (hex(status),hex(expected),values)
        return status,unpack(output) if status == 0 else None

    def add(self, data=b"", **kwargs):
        return self.step(admission(data,**kwargs),data)[1][1]

    def lease(self, handle, offset, length):
        return self.step([4,handle,0,0,0,0,0,offset,length])[1][2]

    def issue(self, lease, count=65536):
        return self.step([5,0,lease,0,0,0,0,0,count])[1]

    def ack(self, lease, operation, status, expected=0):
        return self.step([6,0,lease,operation,0,0,0,0,0,0,0,0,status & MAX],expected=expected)[1]

    def copy(self, handle, start, size, *, expected=0, capacity=None):
        output = Buffer(size+7 if capacity is None else capacity,fill=0xC3)
        before = self.snapshot(),output.bytes()
        status = self.lib.pc_payload_copy(self.state.ptr,self.state.size,self.data.ptr,self.data.size,
                                          handle,start,size,output.ptr,output.size)
        Arena.copies += 1
        assert status == expected,(hex(status),hex(expected))
        assert self.snapshot() == before[0]
        if status:assert output.bytes() == before[1]
        else:assert output.bytes()[size:] == before[1][size:]
        output.assert_canaries();self.check()
        return output.bytes()[:size]

    def io_copy(self, lease, token, size, *, expected=0, capacity=None):
        output = Buffer(size+9 if capacity is None else capacity,fill=0xC7)
        before = self.snapshot(),output.bytes()
        status = self.lib.pc_payload_io_copy(self.state.ptr,self.state.size,self.data.ptr,self.data.size,
                                             lease,token,output.ptr,output.size)
        Arena.copies += 1
        assert status == expected,(hex(status),hex(expected))
        assert self.snapshot() == before[0]
        if status:assert output.bytes() == before[1]
        else:assert output.bytes()[size:] == before[1][size:]
        output.assert_canaries();self.check()
        return output.bytes()[:size]

class Ids:
    def __init__(self):self.next = 1
    def take(self):
        value=self.next;self.next+=1;return value

class ObjectModel:
    """Maps of immutable bodies and explicit ownership interests, not byte-layout emulation."""
    def __init__(self, slots, capacity, lease_capacity, ids=None):
        self.ids=ids or Ids()
        self.identity=self.ids.take()
        self.slots,self.capacity,self.lease_capacity=slots,capacity,lease_capacity
        self.objects={};self.leases={}
        self.retired_objects=self.retired_leases=self.acked=self.abandoned=0

    def globalize(self, result, item=None):
        if item is not None:
            result[9]=item["refs"];result[10]=len(item["leases"])
            result[15]=int(item["handle"] not in self.objects)
        result[20:24]=[len(self.objects),len(self.leases),self.retired_objects,self.retired_leases]
        result[27:32]=[self.acked,self.abandoned,self.identity,
                       self.slots-len(self.objects),self.lease_capacity-len(self.leases)]
        return tuple(result)

    def response(self, op, item=None, lease=None):
        r=[0]*32;r[0]=op
        if item is not None:
            r[1]=item["handle"];r[4:11]=[item["profile"],item["kind"],item["frame_id"],
                item["slot"]*self.capacity,len(item["bytes"]),item["refs"],len(item["leases"])]
            r[16:19]=item["args"]
            if lease is not None:
                r[2]=lease["id"];r[3]=lease["pending"]
                r[7]+=lease["start"]+lease["progress"]
                r[11:14]=[lease["progress"],lease["size"],int(lease["cancel"])]
                r[19]=lease["count"]
        return list(self.globalize(r,item))

    def retire_if_unowned(self,item):
        if item["refs"]==0 and not item["leases"]:
            del self.objects[item["handle"]];self.retired_objects+=1

    def close_lease(self,item,lease,result,reason):
        remaining=lease["size"]-lease["progress"]
        self.abandoned=min(MAX,self.abandoned+remaining)
        item["leases"].remove(lease["id"]);del self.leases[lease["id"]]
        self.retired_leases+=1
        self.retire_if_unowned(item)
        result[11]=lease["progress"];result[14]=reason;result[19]=0;result[26]=remaining
        return 0,self.globalize(result,item)

    def step(self,values,source=b""):
        r=list(values)+[0]*(16-len(values))
        op,handle,lease_id,io_id,profile,kind,frame_id,start,size,a,b,c,bits,*_=r
        if op==1:
            if len(self.objects)==self.slots:return FULL,None
            used={item["slot"] for item in self.objects.values()}
            slot=min(set(range(self.slots))-used)
            handle=self.ids.take()
            item=dict(handle=handle,profile=profile,kind=kind,frame_id=frame_id,bytes=bytes(source[start:start+size]),
                      slot=slot,refs=1,leases=set(),args=(a,b,c))
            self.objects[handle]=item
            return 0,tuple(self.response(op,item))
        if op==11:
            out=self.response(op);out[16:19]=[self.slots,self.capacity,self.lease_capacity]
            return 0,tuple(out)
        if op in (2,3,4,9):
            item=self.objects.get(handle)
            if item is None:return STALE,None
            if op==9:return 0,tuple(self.response(op,item))
            if not item["refs"]:return NOREF,None
            if op==2:
                item["refs"]+=1
                return 0,tuple(self.response(op,item))
            if op==3:
                item["refs"]-=1
                self.retire_if_unowned(item)
                return 0,tuple(self.response(op,item))
            if len(self.leases)==self.lease_capacity:return FULL,None
            token=self.ids.take()
            lease=dict(id=token,handle=handle,start=start,size=size,progress=0,pending=0,count=0,cancel=False)
            self.leases[token]=lease;item["leases"].add(token)
            return 0,tuple(self.response(op,item,lease))
        lease=self.leases.get(lease_id)
        if lease is None:return STALE,None
        item=self.objects[lease["handle"]]
        if op==10:return 0,tuple(self.response(op,item,lease))
        if op==5:
            if lease["pending"]:return BUSY,None
            lease["pending"]=self.ids.take();lease["count"]=min(size,lease["size"]-lease["progress"])
            return 0,tuple(self.response(op,item,lease))
        if op==8:
            if lease["pending"]:return BUSY,None
            return self.close_lease(item,lease,self.response(op,item,lease),4)
        if op==7:
            lease["cancel"]=True
            out=self.response(op,item,lease)
            if lease["pending"]:return 0,tuple(out)
            return self.close_lease(item,lease,out,2)
        if op==6:
            if not lease["pending"] or lease["pending"]!=io_id:return STALE,None
            status=bits if bits < (1<<63) else bits-(1<<64)
            if status < -4095 or status > lease["count"]:return INVALID,None
            out=self.response(op,item,lease);out[24]=bits
            lease["pending"]=lease["count"]=0;out[19]=0
            if status>0:
                lease["progress"]+=status;self.acked=min(MAX,self.acked+status);out[11]=lease["progress"]
            if lease["progress"]==lease["size"]:return self.close_lease(item,lease,out,1)
            if lease["cancel"]:
                if status<0:out[25]=-status
                return self.close_lease(item,lease,out,2)
            if status==0 or status<0 and status not in (-4,-11):
                out[25]=5 if status==0 else -status
                return self.close_lease(item,lease,out,3)
            return 0,self.globalize(out,item)
        raise AssertionError(op)

class PayloadArenaTests(unittest.TestCase):
    randomized_transitions = 0
    actual_write_cases = []
    @classmethod
    def setUpClass(cls):
        cls.library=load_module("runtime/payload_arena")

    @classmethod
    def tearDownClass(cls):
        summary=dict(schema="pipecat.hia.payload-arena-execution.v1",native_steps=Arena.calls,
                     native_copies=Arena.copies,randomized_transitions=cls.randomized_transitions,
                     actual_write_cases=cls.actual_write_cases,
                     source_sha256=cls.library.hia_receipt["source_sha256"],
                     artifact_sha256=cls.library.hia_receipt["artifacts"]["shared"]["artifact_sha256"],
                     full_frame_payload_equivalence=False,native_queue_integration=False)
        path=os.environ.get("PIPECAT_PAYLOAD_REPORT")
        if path:Path(path).write_text(json.dumps(summary,indent=2,sort_keys=True)+"\n")
        print("payload arena: "+json.dumps({k:summary[k] for k in
              ("native_steps","native_copies","randomized_transitions","full_frame_payload_equivalence")},sort_keys=True))

    def test_01_sizes_initialization_and_private_id_domain(self):
        l=self.library
        self.assertEqual(l.pc_payload_state_bytes(1,1),352)
        self.assertEqual(l.pc_payload_state_bytes(256,1024),131200)
        for n,m in ((0,1),(1,0),(257,1),(1,1025),(MAX,MAX)):
            self.assertEqual(l.pc_payload_state_bytes(n,m),0)
        self.assertEqual(l.pc_payload_storage_bytes(16,65536),1048576)
        for n,c in ((0,1),(1,0),(257,1),(1,65537),(17,65536),(MAX,MAX)):
            self.assertEqual(l.pc_payload_storage_bytes(n,c),0)
        a=Arena(l,1,16,1)
        before=a.snapshot()
        self.assertEqual(l.pc_payload_ids_init(a.ids.ptr,a.ids.size),INVALID)
        self.assertEqual(l.pc_payload_arena_init(a.ids.ptr,a.ids.size,a.state.ptr,a.state.size,
                                               a.data.ptr,a.data.size,1,16,1),INVALID)
        self.assertEqual(a.snapshot(),before)
        b=Arena(l,1,16,1,ids=a.ids)
        ha=a.add(b"a",frame_id=7);hb=b.add(b"b",frame_id=7)
        self.assertNotEqual(ha,hb)
        a.step([9,hb],expected=STALE);b.step([9,ha],expected=STALE)
        a.step([3,ha]);hc=a.add(b"c",frame_id=7)
        self.assertGreater(hc,hb)
        a.copy(ha,0,1,expected=STALE)
        self.assertEqual(a.copy(hc,0,1),b"c")

    def test_02_owned_copy_references_and_recycled_slots(self):
        a=Arena(self.library,1,32,2)
        source=bytearray(b"prefix-body-tail")
        h=a.add(source,offset=7,size=4,kind=13,frame_id=42)
        source[7:11]=b"xxxx"
        self.assertEqual(a.copy(h,0,4),b"body")
        out=a.step([2,h])[1];self.assertEqual(out[9],2)
        out=a.step([3,h])[1];self.assertEqual((out[9],out[15]),(1,0))
        self.assertEqual(a.copy(h,1,2),b"od")
        out=a.step([3,h])[1];self.assertEqual((out[9],out[15]),(0,1))
        self.assertEqual(a.data.bytes(),b"\0"*32)
        for op in (2,3,9):a.step([op,h],expected=STALE)
        newer=a.add(b"second")
        self.assertNotEqual(newer,h);self.assertEqual(a.copy(newer,0,6),b"second")
        a.copy(h,0,4,expected=STALE)

    def test_03_explicit_text_audio_control_and_reason_profiles(self):
        good=[
            (b"opaque\xff\0",dict(profile=1,kind=179)),
            ("Привет 🌍".encode(),dict(profile=2,kind=13,args=(0,0,1))),
            (b"llm",dict(profile=2,kind=14,args=(2,1,0))),
            (b"",dict(profile=2,kind=43,args=(1,0,1))),
            (b"\x01\x00\xff\x7f",dict(profile=3,kind=25,args=(48000,2,0))),
            (b"",dict(profile=3,kind=27,args=(MAX>>32,65535,0))),
            (b"",dict(profile=4,kind=9)),
            (b"",dict(profile=4,kind=11)),
            (b"",dict(profile=5,kind=8,args=(0,0,0))),
            (b"",dict(profile=5,kind=10,args=(1,0,0))),
            ("正常结束".encode(),dict(profile=5,kind=8,args=(1,0,0))),
            (b"",dict(profile=6,kind=120,args=(0,0,0))),
            (b"null",dict(profile=6,kind=121,args=(1,0,0))),
            (b'{"code":7,"detail":["ok",true]}',dict(profile=6,kind=120,args=(1,0,0))),
        ]
        a=Arena(self.library,1,128,2)
        for data,kw in good:
            with self.subTest(data=data,profile=kw):
                h=a.add(data,**kw);out=a.step([9,h])[1]
                self.assertEqual((out[4],out[5],out[8]),(kw["profile"],kw["kind"],len(data)))
                self.assertEqual(a.copy(h,0,len(data)),data)
                a.step([3,h])
        bad=[
            (b"raw",dict(profile=0)),(b"raw",dict(profile=7)),
            (b"raw",dict(profile=1,kind=180)),(b"x",dict(profile=1,args=(1,0,0))),
            (b"\xff",dict(profile=2,kind=13)),(b"\xed\xa0\x80",dict(profile=2,kind=13)),
            (b"x",dict(profile=2,kind=25)),(b"x",dict(profile=2,kind=13,args=(3,0,0))),
            (b"xx",dict(profile=3,kind=25,args=(1,2,0))),
            (b"",dict(profile=3,kind=26,args=(0,1,0))),
            (b"",dict(profile=3,kind=26,args=(1,0,0))),
            (b"",dict(profile=3,kind=26,args=(1<<32,1,0))),
            (b"",dict(profile=3,kind=26,args=(1,65536,0))),
            (b"x",dict(profile=4,kind=9)),(b"",dict(profile=4,kind=8)),
            (b"x",dict(profile=5,kind=8,args=(0,0,0))),
            (b"\xff",dict(profile=5,kind=8,args=(1,0,0))),
            (b"1e9999",dict(profile=6,kind=120,args=(1,0,0))),
            (b'"\\ud800"',dict(profile=6,kind=120,args=(1,0,0))),
            (b"true false",dict(profile=6,kind=120,args=(1,0,0))),
            (b"",dict(profile=6,kind=120,args=(1,0,0))),
        ]
        for data,kw in bad:
            with self.subTest(data=data,profile=kw):
                a.step(admission(data,**kw),data,expected=FORMAT)

    def test_04_capacity_ranges_and_exhaustion_are_atomic(self):
        a=Arena(self.library,1,8,1)
        h=a.add(b"abcdefgh")
        a.step(admission(b"x"),b"x",expected=FULL)
        a.step(admission(b"x"*9),b"x"*9,expected=CAPACITY)
        a.step(admission(b"x",offset=2,size=0),b"x",expected=INVALID)
        a.step(admission(b"x",offset=1,size=MAX),b"x",expected=INVALID)
        a.copy(h,7,2,expected=INVALID);a.copy(h,MAX,0,expected=INVALID)
        a.copy(h,0,8,expected=CAPACITY,capacity=7)
        l=a.lease(h,1,6)
        a.step([4,h,0,0,0,0,0,0,1],expected=FULL)
        a.step([4,h,0,0,0,0,0,0,0],expected=INVALID)
        a.step([4,h,0,0,0,0,0,MAX,1],expected=INVALID)
        operation=a.issue(l,4)[3]
        a.io_copy(l,operation,4,expected=CAPACITY,capacity=3)
        a.step([5,0,l,0,0,0,0,0,4],expected=BUSY)
        a.step([8,0,l],expected=BUSY)
        a.ack(l,operation,5,expected=INVALID);a.ack(l,operation,-4096,expected=INVALID)
        a.ack(l,operation+1,1,expected=STALE)
        a.ack(l,operation,-11)
        a.step([5,0,l,0,0,0,0,0,0],expected=INVALID)
        a.step([5,0,l,0,0,0,0,0,65537],expected=INVALID)
        C.memmove(C.c_void_p(a.ids.ptr.value+8),struct.pack("<Q",MAX),8)
        a.step([5,0,l,0,0,0,0,0,4],expected=EXHAUSTED)
        a.step([8,0,l]);a.step([3,h])
        a.step(admission(b"n"),b"n",expected=EXHAUSTED)

    def test_05_partial_ack_retry_and_nonreused_operation_tokens(self):
        a=Arena(self.library,1,32,1)
        h=a.add(b"abcdefghij");l=a.lease(h,2,7)
        first=a.issue(l,5);self.assertEqual((first[7],first[19]),(2,5))
        self.assertEqual(a.io_copy(l,first[3],5),b"cdefg")
        ack=a.ack(l,first[3],2);self.assertEqual((ack[11],ack[14],ack[19]),(2,0,0))
        a.io_copy(l,first[3],5,expected=STALE)
        a.ack(l,first[3],2,expected=STALE)
        second=a.issue(l,5);self.assertNotEqual(first[3],second[3])
        self.assertEqual((second[7],second[19]),(4,5))
        self.assertEqual(a.io_copy(l,second[3],5),b"efghi")
        a.ack(l,second[3],-4)
        third=a.issue(l);self.assertGreater(third[3],second[3])
        self.assertEqual(a.ack(l,third[3],-11)[11],2)
        last=a.issue(l);done=a.ack(l,last[3],5)
        self.assertEqual((done[11],done[14],done[15]),(7,1,0))
        self.assertEqual(done[27],7)
        a.step([10,0,l],expected=STALE)
        self.assertEqual(a.copy(h,0,10),b"abcdefghij")
        a.step([3,h])

    def test_06_last_reference_drop_cannot_release_pending_io(self):
        a=Arena(self.library,1,16,2)
        h=a.add(b"immutable bytes")
        left=a.lease(h,0,5);right=a.lease(h,5,10)
        li=a.issue(left);ri=a.issue(right)
        a.step([3,h])
        self.assertEqual(a.step([9,h])[1][9:11],(0,2))
        a.step([2,h],expected=NOREF)
        a.step([3,h],expected=NOREF)
        a.step([4,h,0,0,0,0,0,0,1],expected=NOREF)
        a.copy(h,0,1,expected=NOREF)
        self.assertEqual(a.io_copy(left,li[3],5),b"immut")
        a.step([7,0,left]);a.step([7,0,left])
        a.step([8,0,left],expected=BUSY)
        a.ack(left,li[3],-11)
        self.assertEqual(a.data.bytes()[:15],b"immutable bytes")
        self.assertEqual(a.io_copy(right,ri[3],10),b"able bytes")
        a.step([7,0,right])
        done=a.ack(right,ri[3],3)
        self.assertEqual((done[11],done[14],done[15],done[26]),(3,2,1,7))
        self.assertEqual(a.data.bytes(),b"\0"*16)
        self.assertEqual(done[27:29],(3,12))
        newer=a.add(b"replacement")
        self.assertNotEqual(newer,h)
        a.io_copy(right,ri[3],10,expected=STALE)
        a.ack(right,ri[3],3,expected=STALE)

    def test_07_cancel_complete_fail_and_idle_lease_release(self):
        for status,cancel,reason in ((4,True,1),(2,True,2),(-11,True,2),
                (0,False,3),(-32,False,3),(-4095,False,3)):
            with self.subTest(status=status,cancel=cancel):
                a=Arena(self.library,1,8,1);h=a.add(b"data");l=a.lease(h,0,4);r=a.issue(l)
                a.step([3,h])
                if cancel:a.step([7,0,l])
                out=a.ack(l,r[3],status)
                self.assertEqual((out[14],out[15]),(reason,1))
                self.assertEqual(out[26],4-max(status,0))
                self.assertEqual(a.data.bytes(),b"\0"*8)
        for op,reason in ((7,2),(8,4)):
            a=Arena(self.library,1,8,1);h=a.add(b"abc");l=a.lease(h,0,3)
            a.step([3,h]);out=a.step([op,0,l])[1]
            self.assertEqual((out[14],out[15],out[26]),(reason,1,3))

    def test_08_invalid_request_capacity_and_borrowed_guards(self):
        a=Arena(self.library,1,16,1);h=a.add(b"abcd")
        for op in (0,12,MAX):a.step([op],expected=INVALID)
        a.step([2,h,99],expected=INVALID)
        a.step([9,h]+[0]*11+[1],expected=INVALID)
        a.step([9,h],out_size=255,expected=CAPACITY)
        a.step([9,h],request_size=127,expected=CAPACITY)
        l=self.library;out=Buffer(256,fill=0xA8);src=Buffer(b"x")
        req=Buffer(packet(admission(b"x")))
        before=a.snapshot(),out.bytes()
        args=[req.ptr,128,src.ptr,1,a.ids.ptr,16,a.state.ptr,a.state.size,a.data.ptr,16,out.ptr,256]
        args[2]=a.data.ptr;args[3]=1
        self.assertEqual(l.pc_payload_step(*args),4<<32)
        args=[req.ptr,128,src.ptr,1,a.ids.ptr,16,a.state.ptr,a.state.size,a.data.ptr,16,out.ptr,256]
        for index,pointer,extent,expected in ((6,None,a.state.size,2<<32),
                (8,C.c_void_p(1),1048577,1<<32),(8,C.c_void_p(MAX-7),16,3<<32)):
            bad=list(args);bad[index]=pointer;bad[index+1]=extent
            self.assertEqual(l.pc_payload_step(*bad),expected)
        self.assertEqual(a.snapshot(),before[0]);self.assertEqual(out.bytes(),before[1])
        self.assertEqual(l.pc_payload_copy(a.state.ptr,a.state.size,a.data.ptr,16,h,0,4,a.data.ptr,4),4<<32)
        C.memmove(C.c_void_p(a.state.ptr.value+16),struct.pack("<Q",MAX),8)
        a.step([11],expected=STATE)

    def test_09_maximum_storage_and_refcount_boundaries(self):
        a=Arena(self.library,16,65536,1024)
        body=bytes(range(256))*256
        h=a.add(body)
        self.assertEqual(a.copy(h,0,len(body)),body)
        C.memmove(C.c_void_p(a.state.ptr.value+128+40),struct.pack("<Q",MAX),8)
        a.step([2,h],expected=EXHAUSTED)
        C.memmove(C.c_void_p(a.state.ptr.value+128+40),struct.pack("<Q",1),8)
        a.step([3,h]);self.assertEqual(a.data.bytes(),b"\0"*1048576)
        ids=Buffer(16);self.assertEqual(self.library.pc_payload_ids_init(ids.ptr,16),0)
        C.memmove(C.c_void_p(ids.ptr.value+8),struct.pack("<Q",MAX-2),8)
        b=Arena(self.library,1,8,1,ids=ids)
        last=b.add(b"last")
        self.assertEqual(last,MAX-1)
        b.step([3,last]);b.step(admission(b"no"),b"no",expected=EXHAUSTED)

    def test_10_actual_nonblocking_write_ack_and_canceled_suffix(self):
        for cancel_before_first in (False,True):
            a=Arena(self.library,1,8192,1);body=bytes(range(256))*32
            h=a.add(body);lease=a.lease(h,0,len(body));request=a.issue(lease)
            read_fd,write_fd=os.pipe2(os.O_CLOEXEC|os.O_NONBLOCK)
            try:
                self.assertEqual(fcntl.fcntl(write_fd,fcntl.F_SETPIPE_SZ,4096),4096)
                a.step([3,h])
                if cancel_before_first:a.step([7,0,lease])
                actual=os.write(write_fd,a.io_copy(lease,request[3],request[19]))
                self.assertEqual(actual,4096)
                result=a.ack(lease,request[3],actual)
                if not cancel_before_first:
                    request=a.issue(lease)
                    self.assertEqual(a.io_copy(lease,request[3],request[19]),body[4096:])
                    a.step([7,0,lease])
                    try:
                        count=os.write(write_fd,a.io_copy(lease,request[3],request[19]))
                        observed=count
                    except BlockingIOError as error:
                        observed=-error.errno
                    self.assertEqual(observed,-11)
                    result=a.ack(lease,request[3],observed)
                self.assertEqual(result[27:29],(4096,4096))
                self.assertEqual((result[14],result[15]),(2,1))
                self.assertEqual(os.read(read_fd,8192),body[:4096])
                self.assertEqual(a.data.bytes(),b"\0"*8192)
                self.actual_write_cases.append(dict(cancel_before_write=cancel_before_first,
                    written=4096,retained_suffix_before_ack=4096,discarded=4096,
                    would_block_observed=not cancel_before_first,retired_after_ack=True))
            finally:
                os.close(read_fd);os.close(write_fd)

    def test_11_independent_object_model_and_storage_invariants(self):
        rng=random.Random(0xA6EAA)
        a=Arena(self.library,4,128,7);model=ObjectModel(4,128,7)
        old_handles=[];old_leases=[];old_ops=[]
        for turn in range(4096):
            source=b""
            objects=list(model.objects.values());leases=list(model.leases.values())
            choice=rng.randrange(11)
            if choice==0 or not objects:
                source=bytes(rng.randrange(256) for _ in range(rng.randrange(0,129)))
                req=admission(source,kind=rng.randrange(180),frame_id=rng.randrange(7))
            elif choice in (1,2):
                item=rng.choice(objects);req=[2 if choice==1 else 3,item["handle"]]
            elif choice==3:
                eligible=[x for x in objects if x["bytes"] and x["refs"]]
                if not eligible:req=[11]
                else:
                    item=rng.choice(eligible);start=rng.randrange(len(item["bytes"]))
                    req=[4,item["handle"],0,0,0,0,0,start,rng.randrange(1,len(item["bytes"])-start+1)]
            elif choice==4 and leases:
                lease=rng.choice(leases);req=[5,0,lease["id"],0,0,0,0,0,rng.randrange(1,129)]
            elif choice==5 and leases:
                lease=rng.choice(leases)
                if lease["pending"]:
                    status=rng.choice([-4,-11,-32,0,rng.randrange(1,lease["count"]+1),lease["count"]])
                    req=[6,0,lease["id"],lease["pending"],0,0,0,0,0,0,0,0,status&MAX]
                else:req=[6,0,lease["id"],1,0,0,0,0,0,0,0,0,1]
            elif choice in (6,7) and leases:
                lease=rng.choice(leases);req=[7 if choice==6 else 8,0,lease["id"]]
            elif choice==8 and old_handles:req=[9,rng.choice(old_handles)]
            elif choice==9 and old_leases:req=[10,0,rng.choice(old_leases)]
            else:req=[11]
            expected,report=model.step(req,source)
            actual,observed=a.step(req,source,expected=None)
            self.assertEqual(actual,expected,(turn,req))
            self.assertEqual(observed,report,(turn,req))
            if actual==0:
                if req[0]==1:old_handles.append(observed[1])
                if req[0]==4:old_leases.append(observed[2])
                if req[0]==5:old_ops.append(observed[3])
            if turn%17==0:
                expected_storage=bytearray(4*128)
                for item in model.objects.values():
                    start=item["slot"]*128;expected_storage[start:start+len(item["bytes"])]=item["bytes"]
                    if item["refs"]:
                        self.assertEqual(a.copy(item["handle"],0,len(item["bytes"])),item["bytes"])
                self.assertEqual(a.data.bytes(),bytes(expected_storage))
                self.assertEqual(unpack(a.ids)[1],model.ids.next)
                for lease in model.leases.values():
                    if lease["pending"]:
                        item=model.objects[lease["handle"]]
                        start=lease["start"]+lease["progress"]
                        self.assertEqual(a.io_copy(lease["id"],lease["pending"],lease["count"]),
                                         item["bytes"][start:start+lease["count"]])
        self.assertEqual(len(old_handles),len(set(old_handles)))
        self.assertEqual(len(old_leases),len(set(old_leases)))
        self.assertEqual(len(old_ops),len(set(old_ops)))
        self.assertEqual(len(set(old_handles+old_leases+old_ops)),len(old_handles+old_leases+old_ops))
        type(self).randomized_transitions+=4096

if __name__=="__main__":
    unittest.main(verbosity=2)

