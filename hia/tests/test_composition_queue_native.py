"""Native lifecycle -> native queue -> native ACK tests.
Python supplies events and buffers, never publication acknowledgements.
"""
from collections import deque
import json
from pathlib import Path
import random
import struct
import unittest
from native import Buffer, load_module

KINDS={x["variant"]:x["id"] for x in json.loads((Path(__file__).resolve().parents[1]/"core/frame_kinds.json").read_text())["kinds"]}
def flat(buffers):
    return [v for b in buffers for v in (b.ptr,b.size)]
def unpack(data):
    return struct.unpack("<"+"Q"*(len(data)//8),data)

class Composition:
    def __init__(self,module,capacity=5,normal=2,timeout=100):
        self.module,self.capacity,self.normal,self.now=module,capacity,normal,0
        self.buffers=[Buffer(module.lifecycle_state_bytes(capacity),fill=0xA5),
                      Buffer(module.composition_arena_bytes(capacity,normal),fill=0xA5),
                      Buffer(8224,fill=0xA5),Buffer(16,fill=0xA5),
                      Buffer(module.composition_queue_bytes(normal),fill=0xA5),Buffer(128,fill=0xA5)]
        config=Buffer(struct.pack("<6Q",capacity,normal,1,2,timeout,0))
        assert module.composition_init(*flat([config,*self.buffers]))==0
        for b in self.buffers:b.assert_canaries()

    def step(self,op,identity=1,*args,now=None,status=0):
        time=self.now if now is None else now
        event=Buffer(struct.pack("<16Q",op,identity,time,*args,*([0]*(13-len(args)))))
        out=Buffer(self.module.composition_output_bytes(self.capacity),fill=0xCC)
        before=[b.bytes() for b in self.buffers[:4]]
        result=self.module.composition_step(*flat([*self.buffers,event,out]))
        assert result==status,(op,identity,args,result,status)
        for b in [*self.buffers,event,out]:b.assert_canaries()
        if result in (4,5,7) or (result==3 and op==7):
            assert [b.bytes() for b in self.buffers[:4]]==before
            assert out.bytes()==bytes([0xCC])*out.size
            return None,[]
        data=unpack(out.bytes())
        assert data[0]<=8*(self.capacity+1)+16
        if op not in (15,24):self.now=time
        return data[:64],[data[64+5*i:69+5*i] for i in range(data[0])]

    def register(self,identity,owner=1,index=0,status=0):
        return self.step(1,owner,identity,index,2,100,status=status)
    def stage(self,identity=1,kind=8,handle=None,frame_id=None,**kwargs):
        return self.step(4,identity,kind,identity*100 if handle is None else handle,
                         identity*1000 if frame_id is None else frame_id,**kwargs)
    def send(self,identity,handle,frame_id=None,kind=None,status=0):
        return self.step(21,identity,handle,handle if frame_id is None else frame_id,
                         KINDS["Text"] if kind is None else kind,status=status)
    def pop(self,identity=1,status=0):
        h,e=self.step(22,identity,status=status)
        return h[48:64],e
    def snapshot(self,identity=1):
        return self.step(15,identity)[0]
    @staticmethod
    def publications(effects):
        return [e for e in effects if e[0]==10]

class CompositionQueueTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module=load_module("core/composition_queue")

    def test_direct_native_dependencies(self):
        claims=self.module.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for field in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
            self.assertFalse(claims[field])
        inputs=json.dumps(self.module.hia_receipt["inputs"])
        self.assertIn("core/queue",inputs)
        self.assertIn("core/lifecycle_commit",inputs)

    def test_actual_queue_ack_and_exact_metadata(self):
        c=Composition(self.module)
        c.stage(kind=120,handle=987654321,frame_id=123456789)
        h,e=c.step(10)
        self.assertEqual((h[6],h[23],h[32],h[43],h[44],h[45]),(2,1,0,1,1,1))
        self.assertEqual(c.publications(e),[(10,1,1,987654321,0)])
        self.assertFalse(any(x[0]==8 for x in e))
        self.assertEqual(c.pop()[0][:7],(1,987654321,123456789,120,0,0,0))
        c.pop(status=3)
        self.assertEqual(c.step(10)[1],[])

    def test_full_result_disposes_only_failed_terminal(self):
        c=Composition(self.module,normal=1)
        c.send(1,111,frame_id=211);c.stage(handle=222,frame_id=322)
        h,e=c.step(10)
        self.assertEqual((h[6],h[15],h[23],h[25]),(5,2,0,1))
        self.assertEqual(c.publications(e),[(10,1,1,222,1)])
        self.assertIn((11,1,222,1,1),e)
        self.assertEqual((h[43],h[44],h[46],h[47]),(1,0,1,1))
        self.assertEqual(c.pop()[0][1:3],(111,211))
        self.assertEqual(c.step(10)[1],[])
        c.pop(status=3)


    def test_closed_queue_drives_closed_failure(self):
        c=Composition(self.module)
        c.step(23);c.stage(handle=555)
        h,e=c.step(10)
        self.assertEqual((h[6],h[15],h[23]),(5,3,0))
        self.assertEqual(c.publications(e),[(10,1,1,555,2)])
        self.assertIn((11,1,555,1,2),e)
        self.assertEqual(c.pop(status=2)[0][15],1)

    def test_reverse_order_is_completed_in_one_native_call(self):
        c=Composition(self.module)
        c.register(2);c.register(3,owner=2);c.register(4)
        for identity in (1,2,3,4):c.stage(identity,kind=9 if identity==3 else 120)
        h,e=c.step(10)
        self.assertEqual([x[1] for x in c.publications(e)],[4,3,2])
        self.assertEqual((h[6],h[32],h[35],h[45]),(0,0,3,3))
        self.assertEqual(c.snapshot(3)[6],3)
        self.assertEqual(c.step(10)[1],[])
        c.step(6,2);c.step(6,4)
        self.assertEqual(c.step(10)[1],[])
        c.step(6,3)
        h,e=c.step(10)
        self.assertEqual([x[1] for x in c.publications(e)],[1])
        self.assertEqual((h[6],h[35],h[32]),(2,0,0))
        for identity in (1,2,3,4):
            self.assertEqual(c.pop(identity)[0][1:4],(identity*100,identity*1000,9 if identity==3 else 120))

    def test_cleanup_closes_output_but_keeps_buffered_handles(self):
        c=Composition(self.module)
        c.register(2);c.send(2,808,frame_id=809)
        c.stage();c.stage(2,handle=810,frame_id=811)
        c.step(10);c.step(6,2)
        self.assertEqual(c.step(10)[0][6],2)
        self.assertEqual(c.pop(2)[0][1:3],(808,809))
        item,_=c.pop(2)
        self.assertEqual(item[1:4],(810,811,8))
        self.assertEqual(item[15],1)
        c.pop(2,status=2)

    def test_first_stage_preserves_handle_frame_id_and_detailed_kind(self):
        c=Composition(self.module)
        c.stage(kind=120,handle=1111,frame_id=2222)
        _,e=c.stage(kind=9,handle=3333,frame_id=4444)
        self.assertIn((9,1,3333,0,0),e)
        h,e=c.step(10)
        self.assertEqual(h[6],2)
        self.assertEqual(c.publications(e)[0][3],1111)
        self.assertEqual(c.pop()[0][1:4],(1111,2222,120))

    def test_mixed_queue_failures_keep_order_and_first_group_cause(self):
        c=Composition(self.module,normal=1)
        for identity in (2,3,4):c.register(identity)
        c.send(3,333);c.step(23,4)
        for identity in (1,2,3,4):c.stage(identity)
        h,e=c.step(10)
        self.assertEqual([(x[1],x[4]) for x in c.publications(e)],[(4,2),(3,1),(2,0)])
        self.assertEqual(h[28],3)
        self.assertEqual(c.snapshot(3)[15],2)
        self.assertEqual(c.snapshot(2)[6],2)
        h,e=c.step(10)
        self.assertEqual((h[6],h[15],h[35]),(5,3,3))
        self.assertEqual(c.publications(e),[])
        self.assertEqual(c.pop(2)[0][1],200)
        self.assertEqual(c.pop(3)[0][1],333)

    def test_external_and_duplicate_ack_are_never_accepted(self):
        c=Composition(self.module)
        c.step(12,1,1,0,status=7)
        c.stage()
        h,e=c.step(10)
        token=c.publications(e)[0][2]
        c.step(12,1,token,0,status=7)
        c.step(12,1,token,1,status=7)
        self.assertEqual(c.snapshot()[23],1)
        self.assertEqual(c.pop()[0][1],100)
        c.pop(status=3)

    def test_only_normal_nonterminal_output_prefill_is_admitted(self):
        c=Composition(self.module)
        for name in ("Start","StartDetailed","Interruption","Cancel","End","EndDetailed","Stop"):
            c.send(1,501,kind=KINDS[name],status=4)
        c.send(1,502,frame_id=0)
        self.assertEqual(c.pop()[0][1:6],(502,0,KINDS["Text"],0,0))
        c.send(1,0,status=4)

    def test_ordinary_backpressure_retains_publisher_ownership(self):
        c=Composition(self.module,normal=1)
        c.send(1,1001)
        h,e=c.send(1,1002,status=1)
        self.assertEqual(e,[])
        self.assertEqual(h[6],0)
        self.assertEqual(c.pop()[0][1],1001)
        c.send(1,1002)
        self.assertEqual(c.pop()[0][1],1002)


    def test_completed_members_prune_without_rebinding_their_output(self):
        c=Composition(self.module,capacity=3)
        c.register(2);c.send(2,202)
        c.step(8,2);c.step(6,2)
        c.register(3)
        self.assertEqual(c.snapshot(2)[1],0)
        self.assertEqual(c.pop(2)[0][1],202)
        c.pop(2,status=2)
        self.assertEqual(c.snapshot(3)[2],3)

    def test_lifetime_binding_capacity_never_reuses_live_output_storage(self):
        c=Composition(self.module,capacity=1)
        c.register(2);c.send(2,222)
        c.step(8,2);c.step(6,2)
        c.register(3,status=1)
        self.assertEqual(c.snapshot()[40:42],(2,2))
        self.assertEqual(c.pop(2)[0][1],222)

    def test_deadline_after_native_child_admission_blocks_root(self):
        c=Composition(self.module,timeout=2)
        c.register(2);c.stage();c.stage(2)
        c.step(10)
        h,e=c.step(11,now=2)
        self.assertEqual((h[6],h[15],h[35]),(5,1,1))
        self.assertEqual(c.publications(e),[])
        self.assertEqual(c.pop(2)[0][1],200)
        c.pop(status=3)

    def test_maximum_runtime_count_and_effect_capacity(self):
        c=Composition(self.module,capacity=31,normal=1)
        for identity in range(2,33):
            c.register(identity)
            c.send(identity,10000+identity)
        for identity in range(1,33):c.stage(identity)
        h,e=c.step(10)
        receipts=c.publications(e)
        self.assertEqual([x[1] for x in receipts],list(range(32,1,-1)))
        self.assertTrue(all(x[4]==1 for x in receipts))
        self.assertEqual(sum(x[0]==11 for x in e),31)
        self.assertEqual((h[43],h[44],h[45]),(31,0,31))
        self.assertEqual(len(e),218)
        self.assertLess(self.module.composition_arena_bytes(31,64),1048576)
        self.assertLess(self.module.composition_output_bytes(31),1048576)
        c.register(33,status=2)  # Shared seal wins over lifetime capacity.

    def test_invalid_input_and_short_output_preserve_persistent_state(self):
        c=Composition(self.module)
        for op,args in ((0,()),(16,()),(20,()),(25,()),(4,(10,900,1)),(21,(0,1,KINDS["Text"]))):
            c.step(op,1,*args,status=4)
        c.step(3,now=5)
        c.step(10,now=4,status=4)
        event=Buffer(struct.pack("<16Q",10,1,5,*([0]*13)))
        out=Buffer(self.module.composition_output_bytes(c.capacity)-1,fill=0x57)
        before=[b.bytes() for b in c.buffers]
        status=self.module.composition_step(*flat([*c.buffers,event,out]))
        self.assertEqual(status,4)
        self.assertEqual([b.bytes() for b in c.buffers],before)
        self.assertEqual(out.bytes(),bytes([0x57])*out.size)

    def test_invalid_initialization_bounds_are_atomic(self):
        self.assertEqual(self.module.composition_queue_bytes(0),0)
        self.assertEqual(self.module.composition_queue_bytes(65),0)
        self.assertEqual(self.module.composition_arena_bytes(32,1),0)
        self.assertEqual(self.module.composition_output_bytes(32),0)
        c=Composition(self.module)
        for config in ((32,1,1,2,100,0),(1,65,1,2,100,0),(1,1,0,2,100,0),(1,1,1,0,100,0)):
            args=Buffer(struct.pack("<6Q",*config))
            before=[b.bytes() for b in c.buffers]
            self.assertEqual(self.module.composition_init(*flat([args,*c.buffers])),4)
            self.assertEqual([b.bytes() for b in c.buffers],before)

    def test_retirement_disposes_unpublished_staged_handle_once(self):
        c=Composition(self.module)
        c.stage(handle=4444)
        c.step(9,1,42)
        h,e=c.step(7)
        self.assertIn((11,1,4444,0,3),e)
        self.assertEqual((h[11],h[12],h[20]),(0,0,0))
        h,e=c.step(7,status=2)
        self.assertEqual(e,[])
        c.pop(status=2)

    def test_retained_child_cannot_disappear_or_dispose_queued_terminal(self):
        c=Composition(self.module,timeout=1)
        c.register(2);c.stage();c.stage(2)
        c.step(10)
        c.step(7,2,status=3)
        c.step(11,now=1)
        _,e=c.step(7)
        self.assertIn((11,1,100,0,3),e)
        self.assertIn((7,2,0,0,0),e)
        _,e=c.step(7,2)
        self.assertFalse(any(x[0]==11 for x in e))
        self.assertEqual(c.pop(2)[0][1],200)
        c.pop(2,status=2)

    def test_packed_queues_against_independent_fifo_model(self):
        rng=random.Random(0xC0A10517)
        c=Composition(self.module,normal=3)
        c.register(2);c.register(3)
        queues={i:deque() for i in (1,2,3)}
        closed=set()
        for index in range(1200):
            identity=rng.choice((1,2,3))
            if index in (800,1000):
                c.step(23,identity)
                closed.add(identity)
            elif rng.randrange(3):
                handle=100000+index
                expected=2 if identity in closed else 1 if len(queues[identity])==3 else 0
                h,_=c.send(identity,handle,frame_id=index,status=expected)
                if expected==0:queues[identity].append((handle,index))
                self.assertEqual(h[56],len(queues[identity]))
            else:
                expected=0 if queues[identity] else 2 if identity in closed else 3
                item,_=c.pop(identity,status=expected)
                if expected==0:self.assertEqual(item[1:3],queues[identity].popleft())
                self.assertEqual(item[8],len(queues[identity]))
        for identity,queue in queues.items():
            while queue:self.assertEqual(c.pop(identity)[0][1:3],queue.popleft())
        self.assertEqual(c.snapshot()[43:45],(0,0))


    def test_publication_against_independent_queue_outcome_matrix(self):
        rng=random.Random(0xACCA11)
        publications=0
        for trial in range(96):
            normal=rng.randrange(1,4)
            child_count=trial%6
            c=Composition(self.module,normal=normal)
            identities=list(range(1,child_count+2))
            for identity in identities[1:]:
                c.register(identity,owner=rng.randrange(1,identity))
            expected={i:deque() for i in identities}
            closed=set()
            terminal={}
            for identity in identities:
                for index in range(rng.randrange(normal+1)):
                    handle=trial*10000+identity*100+index+1
                    frame_id=handle+500000
                    c.send(identity,handle,frame_id=frame_id)
                    expected[identity].append((handle,frame_id,KINDS["Text"]))
                if rng.randrange(4)==0:
                    c.step(23,identity)
                    closed.add(identity)
                terminal[identity]=(trial*10000+identity*100+80,(1<<63)+trial*256+identity,
                                    rng.choice((8,9,120)))
                handle,frame_id,kind=terminal[identity]
                c.stage(identity,kind=kind,handle=handle,frame_id=frame_id)
            outcomes=[]
            first_error=0
            for identity in reversed(identities[1:]):
                result=2 if identity in closed else 1 if len(expected[identity])==normal else 0
                outcomes.append((identity,result))
                if result==0:
                    expected[identity].append(terminal[identity])
                elif first_error==0:
                    first_error=2 if result==1 else 3
            h,e=c.step(10)
            actual=[(x[1],x[4]) for x in c.publications(e)]
            if child_count:
                self.assertEqual(actual,outcomes,(trial,"descendants"))
                self.assertEqual(h[6],0)
                for identity in identities[1:]:
                    c.step(6,identity)
                    closed.add(identity)
                h,e=c.step(10)
                actual.extend((x[1],x[4]) for x in c.publications(e))
            child_error=first_error
            if not first_error:
                result=2 if 1 in closed else 1 if len(expected[1])==normal else 0
                outcomes.append((1,result))
                if result==0:
                    expected[1].append(terminal[1])
                else:
                    first_error=2 if result==1 else 3
            self.assertEqual(actual,outcomes,(trial,"all publications"))
            self.assertEqual(h[6],5 if first_error else 3 if terminal[1][2]==9 else 2)
            self.assertEqual(h[28],first_error)
            self.assertEqual(h[35],child_count if child_error else 0)
            self.assertEqual(h[43],len(outcomes))
            self.assertEqual(h[44],sum(result==0 for _,result in outcomes))
            publications+=len(outcomes)
            for identity in identities:
                while expected[identity]:
                    item,_=c.pop(identity)
                    self.assertEqual(item[1:4],expected[identity].popleft(),(trial,identity))
                c.pop(identity,status=2 if identity in closed else 3)
        self.assertGreater(publications,250)

if __name__=="__main__":
    unittest.main()
