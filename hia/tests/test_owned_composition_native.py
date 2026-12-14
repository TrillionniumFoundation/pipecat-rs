"""Actual native payload refs/leases composed with actual native output queues."""
from collections import deque
import os
import random
import struct
import unittest
from native import Buffer, load_module

INVALID=0x80000001
CAPACITY=0x80000002
FULL=0x80000003
STALE=0x80000004
NOREF=0x80000005
BUSY=0x80000006
FORMAT=0x80000007
STATE=0x80000009

def flat(buffers):
    return [v for b in buffers for v in (b.ptr,b.size)]
def packet(values):
    return struct.pack("<16Q",*values,*([0]*(16-len(values))))
def words(data):
    return struct.unpack("<"+"Q"*(len(data)//8),data)

class Owned:
    def __init__(self,module,children=3,normal=2,slots=12,capacity=128,leases=12,ids=None,timeout=100):
        self.module,self.children=module,children
        self.ids=ids or Buffer(16)
        self.state=Buffer(module.owned_state_bytes(children,normal,slots,leases),fill=0xA5)
        self.storage=Buffer(module.owned_storage_bytes(slots,capacity),fill=0xA5)
        if ids is None:assert module.owned_ids_init(self.ids.ptr,self.ids.size)==0
        config=Buffer(struct.pack("<9Q",children,normal,slots,capacity,leases,1,2,timeout,0))
        assert module.owned_init(*flat([config,self.ids,self.state,self.storage]))==0
        self.capacity=capacity
        self.now=0

    def snapshot(self):
        return self.ids.bytes(),self.state.bytes(),self.storage.bytes()

    def step(self,values,source=b"",status=0):
        event,body=Buffer(packet(values)),Buffer(source)
        out=Buffer(self.module.owned_output_bytes(self.children),fill=0xCC)
        before=self.snapshot()
        actual=self.module.owned_step(*flat([self.ids,self.state,self.storage,event,body,out]))
        assert actual==status,(values,hex(actual),hex(status))
        for b in (self.ids,self.state,self.storage,event,body,out):b.assert_canaries()
        if actual in (4,5,7) or actual>=0x80000000 or (actual==3 and values[0]==7):
            assert self.snapshot()==before
            assert out.bytes()==bytes([0xCC])*out.size
            return None,None,None,[],b""
        data=words(out.bytes())
        header,payload,composition=data[:16],data[16:48],data[48:112]
        effects=[]
        if header[11]:
            effects=[data[112+5*i:117+5*i] for i in range(composition[0])]
        return header,payload,composition,effects,out.bytes()

    def admit(self,body=b"",kind=13,frame_id=1,profile=2,args=(0,0,0),status=0):
        result=self.step([101,0,0,0,profile,kind,frame_id,0,len(body),*args],body,status)
        return result[1][1] if status==0 else None

    def observe(self,handle,status=0):
        return self.step([109,handle],status=status)

    def retain(self,handle,status=0):
        return self.step([102,handle],status=status)

    def release(self,handle,status=0):
        return self.step([103,handle],status=status)

    def stage(self,handle,identity=1,kind=8,frame_id=1,status=0):
        return self.step([4,identity,self.now,kind,handle,frame_id],status=status)

    def send(self,handle,identity=1,kind=13,frame_id=1,status=0):
        return self.step([21,identity,self.now,handle,frame_id,kind],status=status)

    def pop(self,identity=1,status=0):
        return self.step([22,identity,self.now],status=status)

    def event(self,op,identity=1,*args,status=0,now=None):
        if now is not None:self.now=now
        return self.step([op,identity,self.now,*args],status=status)

    def copy(self,handle,size,start=0,status=0):
        result=self.step([112,handle,0,0,0,0,0,start,size],status=status)
        return result[4][384:384+size] if status==0 else b""

    def lease(self,handle,size,start=0,status=0):
        result=self.step([104,handle,0,0,0,0,0,start,size],status=status)
        return result[1][2] if status==0 else None

    def issue(self,lease,size):
        return self.step([105,0,lease,0,0,0,0,0,size])

    def io_copy(self,lease,token,status=0):
        result=self.step([113,0,lease,token],status=status)
        return result[4][384:384+result[0][6]] if status==0 else b""

    def ack(self,lease,token,result,status=0):
        return self.step([106,0,lease,token,0,0,0,0,0,0,0,0,result&((1<<64)-1)],status=status)

class OwnedCompositionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module=load_module("core/owned_composition")

    def test_native_ref_transfer_roundtrip_and_actual_bytes(self):
        o=Owned(self.module)
        handle=o.admit("hello 🌍".encode(),frame_id=901)
        before=o.observe(handle)
        self.assertEqual((before[0][3:6],before[1][9]),((1,0,0),1))
        sent=o.send(handle,frame_id=901)
        self.assertEqual(sent[0][3:6],(0,0,1))
        o.release(handle,status=NOREF)
        o.retain(handle,status=NOREF)
        o.copy(handle,1,status=NOREF)
        received=o.pop()
        self.assertEqual(received[0][3:6],(1,0,0))
        self.assertEqual(received[2][49:52],(handle,901,13))
        self.assertEqual(o.copy(handle,len("hello 🌍".encode())),"hello 🌍".encode())
        self.assertEqual(o.release(handle)[1][15],1)
        o.observe(handle,status=STALE)
        o.copy(handle,1,status=STALE)
        self.assertEqual(o.storage.bytes()[:len("hello 🌍".encode())],bytes(len("hello 🌍".encode())))


    def test_ordinary_full_and_closed_keep_caller_reference(self):
        o=Owned(self.module,normal=1)
        first=o.admit(b"a",frame_id=1)
        second=o.admit(b"b",frame_id=2)
        o.send(first)
        self.assertEqual(o.send(second,frame_id=2,status=1)[0][3:6],(1,0,0))
        self.assertEqual(o.copy(second,1),b"b")
        o.event(23)
        o.send(second,frame_id=2,status=2)
        self.assertEqual(o.observe(second)[1][9],1)
        self.assertEqual(o.pop()[0][2],first)
        o.release(first);o.release(second)
        o.pop(status=2)

    def test_metadata_mismatch_cannot_retag_owned_payload(self):
        o=Owned(self.module)
        handle=o.admit(b"text",frame_id=77)
        o.send(handle,frame_id=78,status=FORMAT)
        o.send(handle,kind=14,frame_id=77,status=FORMAT)
        o.stage(handle,kind=8,frame_id=77,status=FORMAT)
        self.assertEqual(o.observe(handle)[0][3:6],(1,0,0))
        self.assertEqual(o.copy(handle,4),b"text")

    def test_failed_terminal_releases_actual_arena_reference_once(self):
        o=Owned(self.module,normal=1)
        filler=o.admit(b"occupied",frame_id=11)
        terminal=o.admit(b"finish",kind=8,frame_id=12,profile=5,args=(1,0,0))
        o.send(filler,frame_id=11)
        o.stage(terminal,frame_id=12)
        self.assertEqual(o.observe(terminal)[0][3:6],(0,1,0))
        result=o.event(10)
        self.assertEqual((result[2][6],result[2][15],result[0][8]),(5,2,1))
        self.assertIn((111,1,terminal,1,1),result[3])
        self.assertFalse(any(e[0] in (9,11) for e in result[3]))
        o.observe(terminal,status=STALE)
        self.assertEqual(o.event(10)[0][8],0)
        self.assertEqual(o.pop()[0][2],filler)
        self.assertEqual(o.copy(filler,8),b"occupied")

    def test_closed_terminal_and_duplicate_stage_are_native_disposals(self):
        o=Owned(self.module)
        first=o.admit(b"first",kind=8,frame_id=21,profile=5,args=(1,0,0))
        duplicate=o.admit(b"second",kind=8,frame_id=22,profile=5,args=(1,0,0))
        o.stage(first,frame_id=21)
        result=o.stage(duplicate,frame_id=22)
        self.assertIn((109,1,duplicate,0,0),result[3])
        o.observe(duplicate,status=STALE)
        self.assertEqual(o.observe(first)[0][3:6],(0,1,0))
        o.event(23)
        result=o.event(10)
        self.assertIn((111,1,first,1,2),result[3])
        o.observe(first,status=STALE)

    def test_root_and_descendant_transfer_actual_retained_bodies(self):
        o=Owned(self.module)
        o.event(1,1,2,0,2,100)
        root=o.admit(b'{"reason":"done"}',kind=120,frame_id=31,profile=6,args=(1,0,0))
        child=o.admit(b"",kind=9,frame_id=32,profile=4)
        o.stage(root,kind=120,frame_id=31)
        o.stage(child,identity=2,kind=9,frame_id=32)
        result=o.event(10)
        self.assertEqual([e[1] for e in result[3] if e[0]==10],[2])
        self.assertEqual(o.observe(child)[0][3:6],(0,0,1))
        self.assertEqual(o.observe(root)[0][3:6],(0,1,0))
        o.event(6,2)
        result=o.event(10)
        self.assertEqual(result[2][6],2)
        self.assertEqual(o.observe(root)[0][3:6],(0,0,1))
        self.assertEqual(o.pop(2)[0][2],child)
        self.assertEqual(o.copy(child,0),b"")
        o.release(child)
        self.assertEqual(o.pop()[2][49:52],(root,31,120))
        self.assertEqual(o.copy(root,17),b'{"reason":"done"}')
        o.release(root)

    def test_shared_payload_has_separate_owned_refs_for_each_transfer(self):
        o=Owned(self.module,normal=1)
        o.event(1,1,2,0,2,100)
        filler=o.admit(b"busy",frame_id=41)
        shared=o.admit(b"shared",kind=8,frame_id=42,profile=5,args=(1,0,0))
        o.retain(shared)
        o.send(filler,frame_id=41)
        o.stage(shared,frame_id=42)
        o.stage(shared,identity=2,frame_id=42)
        self.assertEqual(o.observe(shared)[0][3:6],(0,2,0))
        o.event(10)
        self.assertEqual(o.observe(shared)[0][3:6],(0,1,1))
        o.event(6,2);o.event(10)
        observed=o.observe(shared)
        self.assertEqual((observed[0][3:6],observed[1][9]),((0,0,1),1))
        self.assertEqual(o.pop(2)[0][2],shared)
        self.assertEqual(o.copy(shared,6),b"shared")
        o.release(shared)
        o.observe(shared,status=STALE)

    def test_worker_cancel_retirement_releases_unpublished_stage(self):
        o=Owned(self.module)
        terminal=o.admit(b"cancelled",kind=8,frame_id=51,profile=5,args=(1,0,0))
        o.stage(terminal,frame_id=51)
        o.event(8)
        self.assertEqual(o.observe(terminal)[0][4],1)
        result=o.event(7)
        self.assertIn((111,1,terminal,0,3),result[3])
        o.observe(terminal,status=STALE)
        self.assertEqual(o.event(7,status=2)[0][8],0)

    def test_pruned_staged_runtime_keeps_ownership_until_explicit_retirement(self):
        o=Owned(self.module)
        o.event(1,1,2,0,2,100)
        terminal=o.admit(b"child",kind=8,frame_id=61,profile=5,args=(1,0,0))
        o.stage(terminal,identity=2,frame_id=61)
        o.event(8,2);o.event(6,2)
        o.event(1,1,3,0,2,100)
        self.assertEqual(o.event(15,2)[2][1],0)
        self.assertEqual(o.observe(terminal)[0][4],1)
        result=o.event(7,2)
        self.assertIn((111,2,terminal,0,3),result[3])
        o.observe(terminal,status=STALE)
        o.event(7,2,status=2)

    def test_shared_identity_source_prevents_cross_arena_handle_rebinding(self):
        first=Owned(self.module,slots=1)
        second=Owned(self.module,slots=1,ids=first.ids)
        a=first.admit(b"one")
        b=second.admit(b"two")
        self.assertNotEqual(a,b)
        first.send(b,status=STALE)
        second.send(a,status=STALE)
        first.release(a)
        fresh=first.admit(b"new")
        self.assertNotIn(fresh,(a,b))
        first.copy(a,1,status=STALE)
        self.assertEqual(first.copy(fresh,3),b"new")


    def test_failed_publication_keeps_pending_bytes_until_actual_write_ack(self):
        o=Owned(self.module,normal=1)
        filler=o.admit(b"x",frame_id=71)
        body=b"hello lease"
        terminal=o.admit(body,kind=8,frame_id=72,profile=5,args=(1,0,0))
        lease=o.lease(terminal,len(body))
        attempt=o.issue(lease,4)[1][3]
        o.send(filler,frame_id=71);o.stage(terminal,frame_id=72);o.event(10)
        pinned=o.observe(terminal)
        self.assertEqual((pinned[0][3:6],pinned[1][9:11]),((0,0,0),(0,1)))
        offset=pinned[1][7]
        o.retain(terminal,status=NOREF)
        o.copy(terminal,1,status=NOREF)
        o.lease(terminal,1,status=NOREF)
        cancelled=o.step([107,0,lease])
        self.assertEqual(cancelled[1][13],1)
        pending=o.io_copy(lease,attempt)
        self.assertEqual(pending,b"hell")
        read_fd,write_fd=os.pipe()
        try:
            actual=os.write(write_fd,pending)
            settled=o.ack(lease,attempt,actual)
            self.assertEqual(os.read(read_fd,actual),pending)
        finally:
            os.close(read_fd);os.close(write_fd)
        self.assertEqual(settled[1][14:16],(2,1))
        self.assertEqual(settled[1][26],len(body)-4)
        self.assertEqual(o.storage.bytes()[offset:offset+len(body)],bytes(len(body)))
        o.observe(terminal,status=STALE)
        o.ack(lease,attempt,actual,status=STALE)
        o.io_copy(lease,attempt,status=STALE)

    def test_real_eagain_retry_cancel_preserves_owner_and_rejects_old_token(self):
        o=Owned(self.module)
        handle=o.admit(b"abcdefghij",frame_id=81)
        lease=o.lease(handle,10)
        first=o.issue(lease,3)[1][3]
        read_fd,write_fd=os.pipe()
        os.set_blocking(write_fd,False)
        try:
            while True:
                try:os.write(write_fd,b"x"*4096)
                except BlockingIOError:break
            try:
                os.write(write_fd,o.io_copy(lease,first))
                self.fail("expected full pipe")
            except BlockingIOError as error:
                self.assertEqual(error.errno,11)
                settled=o.ack(lease,first,-error.errno)
            self.assertEqual(settled[1][11],0)
            second=o.issue(lease,3)[1][3]
            self.assertNotEqual(second,first)
            o.ack(lease,first,1,status=STALE)
            o.step([107,0,lease])
            os.read(read_fd,4096)
            actual=os.write(write_fd,o.io_copy(lease,second))
            finished=o.ack(lease,second,actual)
            self.assertEqual(finished[1][14:16],(2,0))
        finally:
            os.close(read_fd);os.close(write_fd)
        self.assertEqual(o.copy(handle,10),b"abcdefghij")
        self.assertEqual(o.observe(handle)[1][9:11],(1,0))
        o.release(handle)

    def test_empty_payload_full_slots_and_lease_guards(self):
        o=Owned(self.module,slots=1)
        handle=o.admit(b"",kind=9,profile=4)
        self.assertEqual(o.copy(handle,0),b"")
        o.lease(handle,0,status=INVALID)
        o.admit(b"other",status=FULL)
        o.stage(handle,kind=9)
        o.event(10)
        self.assertEqual(o.pop()[0][2],handle)
        o.release(handle)
        fresh=o.admit(b"abc")
        self.assertNotEqual(handle,fresh)
        lease=o.lease(fresh,3)
        token=o.issue(lease,2)[1][3]
        o.step([105,0,lease,0,0,0,0,0,2],status=BUSY)
        o.step([108,0,lease],status=BUSY)
        o.ack(lease,token,3,status=INVALID)
        o.ack(lease,token,1)
        token2=o.issue(lease,3)[1][3]
        self.assertEqual(o.io_copy(lease,token2),b"bc")
        o.ack(lease,token2,2)
        o.step([110,0,lease],status=STALE)
        o.release(fresh)

    def test_native_formats_and_short_output_fail_without_consuming_ownership(self):
        o=Owned(self.module)
        o.admit(b"\xff",status=FORMAT)
        o.admit(b"1e9999",kind=120,profile=6,args=(1,0,0),status=FORMAT)
        handle=o.admit(b"valid",frame_id=91)
        o.stage(handle,frame_id=91,status=FORMAT)
        o.event(12,1,1,0,status=7)
        event=Buffer(packet([21,1,0,handle,91,13]))
        source=Buffer(b"")
        out=Buffer(self.module.owned_output_bytes(o.children)-1,fill=0x5A)
        before=o.snapshot()
        status=self.module.owned_step(*flat([o.ids,o.state,o.storage,event,source,out]))
        self.assertEqual(status,CAPACITY)
        self.assertEqual(o.snapshot(),before)
        self.assertEqual(out.bytes(),bytes([0x5A])*out.size)
        self.assertEqual(o.copy(handle,5),b"valid")

    def test_profile_bounds_reinitialization_and_native_receipt(self):
        self.assertEqual(self.module.owned_state_bytes(8,1,1,1),0)
        self.assertEqual(self.module.owned_state_bytes(0,9,1,1),0)
        self.assertEqual(self.module.owned_state_bytes(0,1,33,1),0)
        self.assertEqual(self.module.owned_storage_bytes(1,4097),0)
        self.assertLess(self.module.owned_state_bytes(7,8,32,32),1048576)
        self.assertEqual(self.module.owned_storage_bytes(32,4096),131072)
        claims=self.module.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for field in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
            self.assertFalse(claims[field])
        o=Owned(self.module)
        config=Buffer(struct.pack("<9Q",3,2,12,128,12,1,2,100,0))
        before=o.snapshot()
        self.assertEqual(self.module.owned_init(*flat([config,o.ids,o.state,o.storage])),INVALID)
        self.assertEqual(o.snapshot(),before)
        self.assertEqual(self.module.owned_ids_init(o.ids.ptr,o.ids.size),INVALID)


    def test_maximum_profile_and_last_byte_io_lease(self):
        o=Owned(self.module,children=7,normal=8,slots=32,capacity=4096,leases=32)
        body=b"A"*4095+b"Z"
        handle=o.admit(body,frame_id=101)
        o.send(handle,frame_id=101);o.pop()
        self.assertEqual(o.copy(handle,4096),body)
        lease=o.lease(handle,1,start=4095)
        token=o.issue(lease,65536)[1][3]
        o.release(handle)
        self.assertEqual(o.io_copy(lease,token),b"Z")
        self.assertEqual(o.ack(lease,token,1)[1][15],1)
        self.assertEqual(o.storage.bytes(),bytes(o.storage.size))

    def test_duplicate_alias_releases_only_the_newly_offered_ref(self):
        o=Owned(self.module)
        handle=o.admit(b"same",kind=8,frame_id=111,profile=5,args=(1,0,0))
        o.retain(handle)
        o.stage(handle,frame_id=111)
        result=o.stage(handle,frame_id=111)
        self.assertIn((109,1,handle,0,0),result[3])
        self.assertEqual(o.observe(handle)[0][3:6],(0,1,0))
        self.assertEqual(o.observe(handle)[1][9],1)
        o.event(10);o.pop()
        self.assertEqual(o.copy(handle,4),b"same")
        o.release(handle)

    def test_multiple_descendant_failures_release_exact_native_refs(self):
        o=Owned(self.module,normal=1)
        for identity in (2,3,4):o.event(1,1,identity,0,2,100)
        filler=o.admit(b"buffered",frame_id=120)
        o.send(filler,identity=3,frame_id=120)
        o.event(23,4)
        terminals={}
        for identity in (1,2,3,4):
            handle=o.admit(("term"+str(identity)).encode(),kind=8,frame_id=120+identity,profile=5,args=(1,0,0))
            terminals[identity]=handle
            o.stage(handle,identity=identity,frame_id=120+identity)
        result=o.event(10)
        self.assertEqual([(e[1],e[4]) for e in result[3] if e[0]==10],[(4,2),(3,1),(2,0)])
        self.assertEqual(result[0][8],2)
        o.observe(terminals[4],status=STALE)
        o.observe(terminals[3],status=STALE)
        self.assertEqual(o.observe(terminals[2])[0][3:6],(0,0,1))
        self.assertEqual(o.observe(terminals[1])[0][3:6],(0,1,0))
        self.assertEqual(o.event(10)[2][15],3)
        o.event(7)
        o.observe(terminals[1],status=STALE)
        self.assertEqual(o.pop(2)[0][2],terminals[2])
        self.assertEqual(o.copy(terminals[2],5),b"term2")
        o.release(terminals[2])
        self.assertEqual(o.pop(3)[0][2],filler)
        o.release(filler)
        self.assertEqual(o.storage.bytes(),bytes(o.storage.size))

    def test_independent_reference_counts_and_fifo_ownership_model(self):
        rng=random.Random(0x0A11CE)
        o=Owned(self.module,normal=3,slots=8,capacity=64,leases=4)
        objects={}
        queue=deque()
        retired=[]
        next_frame=1
        for step in range(1200):
            op=rng.choice(("add","retain","release","send","pop","copy"))
            if op=="add" or not objects:
                body=("body-"+str(next_frame)).encode()
                if len(objects)==8:
                    o.admit(body,frame_id=next_frame,status=FULL)
                else:
                    handle=o.admit(body,frame_id=next_frame)
                    self.assertNotIn(handle,retired)
                    objects[handle]=dict(body=body,frame=next_frame,caller=1,queued=0)
                    next_frame+=1
            elif op=="pop":
                if queue:
                    handle=queue.popleft()
                    result=o.pop()
                    self.assertEqual(result[0][2],handle)
                    objects[handle]["queued"]-=1
                    objects[handle]["caller"]+=1
                else:o.pop(status=3)
            else:
                handle=rng.choice(list(objects))
                obj=objects[handle]
                if op=="retain":
                    o.retain(handle,status=0 if obj["caller"] else NOREF)
                    if obj["caller"]:obj["caller"]+=1
                elif op=="release":
                    if obj["caller"]:
                        o.release(handle)
                        obj["caller"]-=1
                        if obj["caller"]+obj["queued"]==0:
                            retired.append(handle)
                            del objects[handle]
                    else:o.release(handle,status=NOREF)
                elif op=="send":
                    expected=NOREF if obj["caller"]==0 else 1 if len(queue)==3 else 0
                    o.send(handle,frame_id=obj["frame"],status=expected)
                    if expected==0:
                        obj["caller"]-=1;obj["queued"]+=1;queue.append(handle)
                elif op=="copy":
                    if obj["caller"]:self.assertEqual(o.copy(handle,len(obj["body"])),obj["body"])
                    else:o.copy(handle,1,status=NOREF)
            for handle,obj in objects.items():
                observed=o.observe(handle)
                self.assertEqual(observed[0][3:6],(obj["caller"],0,obj["queued"]))
                self.assertEqual(observed[1][9],obj["caller"]+obj["queued"])
            if retired and step%19==0:o.observe(rng.choice(retired),status=STALE)
        while queue:
            handle=queue.popleft()
            self.assertEqual(o.pop()[0][2],handle)
            objects[handle]["queued"]-=1;objects[handle]["caller"]+=1
        for handle,obj in objects.items():
            self.assertEqual(o.copy(handle,len(obj["body"])),obj["body"])
            for _ in range(obj["caller"]):o.release(handle)
            o.observe(handle,status=STALE)
        self.assertEqual(o.storage.bytes(),bytes(o.storage.size))

if __name__=="__main__":
    unittest.main()
