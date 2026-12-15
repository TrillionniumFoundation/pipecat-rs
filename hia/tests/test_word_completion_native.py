"""Complete native tracker lifecycle, original-Rust traces, and atomic ownership gates."""
from __future__ import annotations
import copy,ctypes as C,gzip,hashlib,json,os,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT
import word_completion_build_oracle as original
from word_completion_cases import cases,wire
from word_completion_native_support import Driver,packet,parse_tracker,TRACKER_BYTES,MAP_BYTES,OUTPUT_BYTES,SMALL,ARGUMENT,STATE,STALE,ALLOC

HERE=Path(__file__).resolve().parent
FIXTURE=HERE/'data/word_completion_original.json.gz'
def read_fixture():return original.validate_fixture(json.loads(gzip.decompress(FIXTURE.read_bytes())))
def offset(buffer,n):return C.c_void_p(buffer.ptr.value+n)

class WordCompletionNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.driver=Driver()

    def test_01_complete_original_traces_every_event_and_snapshot(self):
        controls=read_fixture();live=original.load(os.environ['PIPECAT_WORD_COMPLETION_ORACLE']) if os.environ.get('PIPECAT_WORD_COMPLETION_ORACLE') else None
        for (label,case),control in zip(cases(),controls['observations'],strict=True):
            with self.subTest(label=label):
                observed=self.driver.observe(case)
                self.assertEqual(observed,control['result'])
                if live:self.assertEqual(observed,original.observe(live,case))
        receipt=controls['receipt']['execution']
        print(json.dumps(dict(word_completion_original_traces=len(controls['observations']),
            original_events=receipt['retained_events'],original_snapshots=receipt['retained_snapshots'],
            fresh_original=bool(live),fresh_original_trace_calls=2*len(controls['observations']) if live else 0,
            native_events=self.driver.events,native_snapshots=self.driver.snapshots,
            observations_sha256=receipt['observations_sha256'])),flush=True)

    def test_02_all_constructor_capacity_and_snapshot_failures_are_atomic(self):
        d=self.driver;case=dict(generation=11,tts='forty two dollars',display='$42',llm='<b>$42</b>',events=[])
        status,t,m,_=d.create(case);self.assertEqual(status,0)
        used=struct.unpack_from('<Q',m.bytes(),8)[0]
        for tc,mc in [(0,MAP_BYTES),(TRACKER_BYTES-1,MAP_BYTES),(TRACKER_BYTES,0),(TRACKER_BYTES,used-1)]:
            status,_,_,_=d.create(case,tracker_capacity=tc,map_capacity=mc);self.assertEqual(status,SMALL)
        status,exact,em,_=d.create(case,map_capacity=used);self.assertEqual(status,0)
        self.assertEqual(d.snapshot(exact,em),d.snapshot(t,m))
        o=Buffer(OUTPUT_BYTES,fill=0x34);n=d.lib.pc_word_completion_snapshot(t.ptr,t.size,m.ptr,m.size,o.ptr,o.size)
        before=(t.bytes(),m.bytes())
        for capacity in [0,n-1]:
            short=Buffer(capacity,fill=0x3c)
            self.assertEqual(d.lib.pc_word_completion_snapshot(t.ptr,t.size,m.ptr,m.size,short.ptr,short.size),SMALL)
            self.assertEqual(short.bytes(),b'\x3c'*capacity);short.assert_canaries()
            self.assertEqual(before,(t.bytes(),m.bytes()))
        for event in [dict(op='add',generation=11,word='forty'),dict(op='complete',generation=11,overflow=' next ')]:
            rc,_,_=d.event(t,m,event,0);self.assertEqual(rc,SMALL);self.assertEqual(before,(t.bytes(),m.bytes()))
            ct,cm=Buffer(before[0]),Buffer(before[1]);rc,_,_=d.event(ct,cm,event)
            self.assertLess(rc,0x80000000)
            rc2,_,_=d.event(t,m,event,rc-1);self.assertEqual(rc2,SMALL);self.assertEqual(before,(t.bytes(),m.bytes()))
            rc2,_,_=d.event(t,m,event,rc);self.assertEqual(rc2,rc)
            self.assertEqual((t.bytes(),m.bytes()),(ct.bytes(),cm.bytes()))
            t,m=Buffer(before[0]),Buffer(before[1])

    def test_03_generation_and_word_validation_precede_completed_events(self):
        d=self.driver;status,t,m,_=d.create(dict(generation=2**64-2,tts='hello',llm='hello',events=[]));self.assertEqual(status,0)
        for completed in (False,True):
            if completed:self.assertLess(d.event(t,m,dict(op='complete',generation=2**64-2,overflow=None))[0],0x80000000)
            before=(t.bytes(),m.bytes())
            for op in ('add','complete'):
                key='word' if op=='add' else 'overflow'
                for generation,word,expected in [(7,b'\xff'*4097,STALE),(2**64-2,b'\xff'*4097,0x80000001),(2**64-2,b'x'*4097,0x80000014)]:
                    self.assertEqual(d.event(t,m,dict(op=op,generation=generation,**{key:word}))[0],expected)
                    self.assertEqual(before,(t.bytes(),m.bytes()))
            self.assertEqual(d.lib.pc_word_completion_reset(t.ptr,t.size,m.ptr,m.size,2**64-2),STALE)
            self.assertEqual(before,(t.bytes(),m.bytes()))
        self.assertEqual(d.lib.pc_word_completion_reset(t.ptr,t.size,m.ptr,m.size,2**64-1),0)
        self.assertEqual(d.lib.pc_word_completion_reset(t.ptr,t.size,m.ptr,m.size,0),STALE)
        self.assertEqual(d.snapshot(t,m)['generation'],2**64-1)
        for raw in [b'\xff',b'\xc0\x80',b'\xed\xa0\x80',b'\xf4\x90\x80\x80',b'\xe2\x82']:
            q=Buffer(raw);before=(t.bytes(),m.bytes())
            self.assertEqual(d.lib.pc_word_completion_belongs(t.ptr,t.size,m.ptr,m.size,q.ptr,q.size),0x80000001)
            self.assertEqual(before,(t.bytes(),m.bytes()));q.assert_canaries()

    def test_04_advanced_maps_independent_llm_views_reset_and_retirement(self):
        d=self.driver
        for has in (False,True):
            case=dict(constructor='from_map',generation=50,tts='hello world',display='hello world',llm=None,
                      map_events=['hello'],has_llm=has,events=[])
            status,t,m,_=d.create(case,tracker_capacity=TRACKER_BYTES+23,map_capacity=MAP_BYTES+17);self.assertEqual(status,0)
            first=d.snapshot(t,m);self.assertEqual(first['map']['raw_pos'],5)
            self.assertEqual(first['accumulated_user'],'');self.assertEqual(first['accumulated_tts'],'hello')
            self.assertEqual(first['accumulated_llm'],'' if has else None)
            self.assertEqual(first['remaining_llm'],'hello world' if has else None)
            self.assertLess(d.event(t,m,dict(op='add',generation=50,word='world'))[0],0x80000000)
            last=d.snapshot(t,m)['last'];self.assertEqual(last['source_text'],'hello world' if has else None)
            self.assertEqual(d.lib.pc_word_completion_reset(t.ptr,t.size,m.ptr,m.size,51),0)
            value=d.snapshot(t,m);self.assertIsNone(value['last']);self.assertFalse(value['has_unreported_text'])
            self.assertEqual(value['map']['raw_pos'],0);self.assertEqual(t.bytes()[256:TRACKER_BYTES],bytes(TRACKER_BYTES-256))
            used=struct.unpack_from('<Q',m.bytes(),8)[0];ttail,mtail=t.bytes()[TRACKER_BYTES:],m.bytes()[used:]
            self.assertEqual(d.lib.pc_word_completion_clear(t.ptr,t.size,m.ptr,m.size),0)
            self.assertEqual(t.bytes()[:TRACKER_BYTES],bytes(TRACKER_BYTES));self.assertEqual(m.bytes()[:used],bytes(used))
            self.assertEqual(t.bytes()[TRACKER_BYTES:],ttail);self.assertEqual(m.bytes()[used:],mtail)
            before=(t.bytes(),m.bytes());self.assertEqual(d.event(t,m,dict(op='add',generation=51,word='hello'))[0],STATE)
            self.assertEqual(before,(t.bytes(),m.bytes()));t.assert_canaries();m.assert_canaries()

    def test_05_malformed_owned_state_and_word_utf8_partitions(self):
        d=self.driver;status,t,m,_=d.create(dict(generation=9,tts='é café',llm='é café',events=[]));self.assertEqual(status,0)
        d.event(t,m,dict(op='add',generation=9,word='é'))
        valid_t,valid_m=t.bytes(),m.bytes();mutations=[]
        for off,val in [(0,0),(8,TRACKER_BYTES+1),(24,2),(32,65537),(40,65537),(48,65537),(56,65537),
                        (64,2),(72,2),(80,2),(88,2),(96,65537),(104,2),(112,4097),(120,2),(128,65537),
                        (136,99),(144,65537),(152,2),(160,4)]:
            raw=bytearray(valid_t);struct.pack_into('<Q',raw,off,val);mutations.append((raw,valid_m))
        raw=bytearray(valid_t);raw[256]=0xff;mutations.append((raw,valid_m))
        raw=bytearray(valid_t);struct.pack_into('<Q',raw,96,1);struct.pack_into('<Q',raw,112,1);struct.pack_into('<Q',raw,104,1)
        mutations.append((raw,valid_m))
        for off,val in [(0,0),(8,2**64-1),(64,0),(72,4097),(104,4097),(160,4097),(168,65537),(224,4097),(256,0)]:
            raw=bytearray(valid_m);struct.pack_into('<Q',raw,off,val);mutations.append((valid_t,raw))
        mutations.extend([(b'',valid_m),(valid_t,b''),(valid_t[:TRACKER_BYTES-1],valid_m)])
        for tr,mr in mutations:
            t,m=Buffer(tr),Buffer(mr);before=(t.bytes(),m.bytes());o=Buffer(512,fill=0x9a);q=Buffer(b'\xff')
            self.assertEqual(d.lib.pc_word_completion_snapshot(t.ptr,t.size,m.ptr,m.size,o.ptr,o.size),STATE)
            self.assertEqual(d.lib.pc_word_completion_belongs(t.ptr,t.size,m.ptr,m.size,q.ptr,q.size),STATE)
            self.assertEqual(d.lib.pc_word_completion_add(t.ptr,t.size,m.ptr,m.size,10,q.ptr,q.size,o.ptr,o.size),STATE)
            self.assertEqual(d.lib.pc_word_completion_complete(t.ptr,t.size,m.ptr,m.size,10,1,q.ptr,q.size,o.ptr,o.size),STATE)
            self.assertEqual(d.lib.pc_word_completion_reset(t.ptr,t.size,m.ptr,m.size,10),STATE)
            self.assertEqual(d.lib.pc_word_completion_clear(t.ptr,t.size,m.ptr,m.size),STATE)
            self.assertEqual(before,(t.bytes(),m.bytes()));self.assertEqual(o.bytes(),b'\x9a'*512)
            for b in (t,m,q,o):b.assert_canaries()

    def test_06_constructor_packet_profile_presence_and_original_error_order(self):
        d=self.driver;base=packet(dict(generation=1,tts='hello',display='hello',llm='hello'))
        variants=[]
        for off,val,expected in [(0,0,ARGUMENT),(8,1,ARGUMENT),(16,2,ARGUMENT),(128,1,ARGUMENT),
            (72,2**64-1,ARGUMENT),(80,2**64-1,ARGUMENT),(88,2**64-1,ARGUMENT),(104,2**64-1,ARGUMENT),
            (24,65537,0x80000003),(32,4097,0x80000003),(40,4097,0x80000003),(48,4097,0x80000003),
            (56,4000001,0x80000003),(64,4097,0x80000003),(24,0,0x80000011)]:
            raw=bytearray(base);struct.pack_into('<Q',raw,off,val);variants.append((raw,1,expected))
        raw=bytearray(base);raw[136]=0xff;variants.append((raw,1,0x80000001))
        variants.extend([(base[:135],1,ARGUMENT),(base,2,ARGUMENT)])
        for raw,display,expected in variants:
            p=Buffer(raw);t=Buffer(TRACKER_BYTES,fill=0x1a);m=Buffer(MAP_BYTES,fill=0x2b)
            self.assertEqual(d.lib.pc_word_completion_new(p.ptr,p.size,1,display,t.ptr,t.size,m.ptr,m.size),expected)
            self.assertEqual(p.bytes(),bytes(raw));self.assertEqual(t.bytes(),b'\x1a'*TRACKER_BYTES);self.assertEqual(m.bytes(),b'\x2b'*MAP_BYTES)
            for b in (p,t,m):b.assert_canaries()
        raw=bytearray(packet(dict(generation=1,tts='<>a<open',llm=None)))
        for off in (88,96,104,112):struct.pack_into('<Q',raw,off,2**64-1)
        p=Buffer(raw);t=Buffer(TRACKER_BYTES);m=Buffer(MAP_BYTES)
        self.assertEqual(d.lib.pc_word_completion_new(p.ptr,p.size,1,0,t.ptr,t.size,m.ptr,m.size),0)
        self.assertEqual(d.snapshot(t,m)['remaining_user'],'<>a<open')
        zero=dict(generation=1,tts='',limits=[0,4096,4096,4096,4000000,3],events=[])
        self.assertEqual(d.create(zero)[0],0x80000010)
        zero['tts']='x';self.assertEqual(d.create(zero)[0],0x80000011)

    def test_07_borrowed_abi_aliases_extents_wrap_null_and_unaligned_buffers(self):
        d=self.driver;case=dict(generation=5,tts='你好 café',llm='<b>你好 café</b>',events=[])
        status,t,m,_=d.create(case);self.assertEqual(status,0);p=Buffer(packet(case));o=Buffer(OUTPUT_BYTES);q=Buffer('你好'.encode())
        before=(t.bytes(),m.bytes(),o.bytes())
        for bad,size,expected in [(p.ptr,1048577,1<<32),(None,p.size,2<<32),(C.c_void_p(2**64-8),16,3<<32)]:
            self.assertEqual(d.lib.pc_word_completion_new(bad,size,5,0,t.ptr,t.size,m.ptr,m.size),expected)
        self.assertEqual(d.lib.pc_word_completion_new(p.ptr,p.size,5,0,t.ptr,t.size,t.ptr,t.size),4<<32)
        self.assertEqual(d.lib.pc_word_completion_snapshot(t.ptr,t.size,m.ptr,m.size,t.ptr,t.size),4<<32)
        self.assertEqual(d.lib.pc_word_completion_add(t.ptr,t.size,m.ptr,m.size,5,offset(m,288),6,o.ptr,o.size),4<<32)
        self.assertEqual(d.lib.pc_word_completion_complete(t.ptr,t.size,m.ptr,m.size,5,0,q.ptr,q.size,m.ptr,m.size),4<<32)
        self.assertEqual(d.lib.pc_word_completion_reset(t.ptr,t.size,t.ptr,t.size,6),4<<32)
        self.assertEqual(d.lib.pc_word_completion_clear(t.ptr,t.size,t.ptr,t.size),4<<32)
        self.assertEqual(d.lib.pc_word_completion_belongs(t.ptr,t.size,m.ptr,m.size,offset(m,288),6),1)
        self.assertEqual(before,(t.bytes(),m.bytes(),o.bytes()))
        self.assertEqual(d.lib.pc_word_completion_snapshot(None,0,m.ptr,m.size,o.ptr,o.size),STATE)
        raw=packet(case);pp=Buffer(b'\x91'+raw+b'\x92');tt=Buffer(TRACKER_BYTES+2,fill=0x53);mm=Buffer(MAP_BYTES+2,fill=0x54)
        self.assertEqual(d.lib.pc_word_completion_new(offset(pp,1),len(raw),5,0,offset(tt,1),TRACKER_BYTES,offset(mm,1),MAP_BYTES),0)
        oo=Buffer(OUTPUT_BYTES+2,fill=0x55);qq=Buffer(b'\x61'+q.bytes()+b'\x62')
        n=d.lib.pc_word_completion_add(offset(tt,1),TRACKER_BYTES,offset(mm,1),MAP_BYTES,5,offset(qq,1),q.size,offset(oo,1),OUTPUT_BYTES)
        control,_,co=d.event(t,m,dict(op='add',generation=5,word='你好'))
        self.assertEqual(n,control);self.assertEqual(oo.bytes()[1:1+n],co.bytes()[:n])
        self.assertEqual(tt.bytes()[1:-1],t.bytes())
        used=struct.unpack_from('<Q',m.bytes(),8)[0]
        self.assertEqual(mm.bytes()[1:1+used],m.bytes()[:used]);self.assertEqual(mm.bytes()[1+used:-1],b'\x54'*(MAP_BYTES-used))
        for b,marker in [(tt,0x53),(mm,0x54),(oo,0x55)]:
            self.assertEqual(b.bytes()[0],marker);self.assertEqual(b.bytes()[-1],marker)
        for b in (t,m,p,q,o,pp,tt,mm,oo,qq):b.assert_canaries()

    def test_08_every_real_private_allocation_fault_is_atomic_and_erased(self):
        from word_completion_ownership import ALLOCATOR_C
        with tempfile.TemporaryDirectory(prefix='word-completion-owner-') as directory:
            directory=Path(directory);source=directory/'probe.c';library=directory/'probe.so';source.write_text(ALLOCATOR_C)
            subprocess.run([os.environ.get('CC','cc'),'-shared','-fPIC','-O2','-fno-builtin','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],capture_output=True,text=True,check=True)
            result=subprocess.run([sys.executable,'-B',str(HERE/'word_completion_ownership.py')],env=dict(os.environ,LD_PRELOAD=str(library)),capture_output=True,text=True,timeout=120)
            self.assertEqual(result.returncode,0,result.stdout+result.stderr)
            evidence=json.loads(result.stdout);self.assertEqual(evidence['status'],'PASS')
            self.assertEqual(evidence['calls'],63);self.assertEqual(evidence['faults'],36)
            self.assertEqual(evidence['admission_refusals'],8);self.assertEqual(evidence['dirty_frees'],0)
            print(json.dumps(evidence,sort_keys=True),flush=True)

    def test_09_retained_original_execution_digest_rejects_output_mutations(self):
        control=read_fixture();mutations=[]
        changed=copy.deepcopy(control);changed['observations'][0]['result']['initial']['generation']+=1;mutations.append(changed)
        changed=copy.deepcopy(control);changed['observations'][0]['result']['events'][0]['result']={'ok':False,'error':'StaleGeneration'};mutations.append(changed)
        changed=copy.deepcopy(control);changed['observations'].pop();mutations.append(changed)
        changed=copy.deepcopy(control);changed['receipt']['execution']['observations_sha256']='00'*32;mutations.append(changed)
        changed=copy.deepcopy(control);changed['receipt']['execution']['retained_snapshots']-=1;mutations.append(changed)
        changed=copy.deepcopy(control);changed['receipt']['source_snapshot'][0]['sha256']='00'*32;mutations.append(changed)
        changed=copy.deepcopy(control);changed['cases_sha256']='00'*32;mutations.append(changed)
        for value in mutations:
            with self.assertRaises(ValueError):original.validate_fixture(value)

    def test_10_fixed_profile_direct_machine_code_and_deterministic_author(self):
        from native import _build
        assembled,_=_build.module_inputs(HIA_ROOT/'text/word_completion.hia',HIA_ROOT)
        lines=assembled.decode().splitlines();self.assertLessEqual(len(lines),16384)
        self.assertLessEqual(sum(line.startswith('fn ') for line in lines),128)
        self.assertLessEqual(max(line.count(':') for line in lines if line.startswith('block ')),16)
        claims=self.driver.lib.hia_receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
        for key in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used','rust_reference_required'):self.assertFalse(claims[key])
        hepta=os.environ.get('PIPECAT_HEPTA_ROOT')
        if hepta:
            run=subprocess.run([sys.executable,'-I','-B',str(HIA_ROOT/'text/generate_word_completion.py'),'--hepta',hepta,'--check'],capture_output=True,text=True,timeout=120)
            self.assertEqual(run.returncode,0,run.stdout+run.stderr)
            info=json.loads(run.stdout);self.assertEqual(info['closure_functions'],125);self.assertLessEqual(info['max_block_parameters'],16)
        print(json.dumps(dict(word_completion_direct_native=True,generator_reproduced=bool(hepta))),flush=True)

    def test_11_maximum_payload_owned_inputs_and_absent_overflow(self):
        d=self.driver;case=dict(generation=1,tts='a'*65536,display='a'*65536,llm='a'*65536)
        p=Buffer(packet(case));t=Buffer(TRACKER_BYTES);m=Buffer(MAP_BYTES)
        self.assertEqual(d.lib.pc_word_completion_new(p.ptr,p.size,1,1,t.ptr,t.size,m.ptr,m.size),0)
        C.memset(p.ptr,0,p.size)
        q=Buffer(b'x'*4096);o=Buffer(OUTPUT_BYTES+19,fill=0xab)
        n=d.lib.pc_word_completion_complete(t.ptr,t.size,m.ptr,m.size,1,1,q.ptr,q.size,o.ptr,o.size)
        self.assertEqual(n,OUTPUT_BYTES);self.assertEqual(struct.unpack_from('<Q',t.bytes(),8)[0],TRACKER_BYTES)
        C.memset(q.ptr,0,q.size);value=d.snapshot(t,m)
        self.assertEqual(value['last']['word'],'a'*65536);self.assertEqual(value['last']['source_text'],'a'*65536)
        self.assertEqual(value['last']['overflow'],'x'*4096);self.assertEqual(value['last']['source_span'],[0,65536])
        self.assertEqual(value['map']['raw_pos'],0);self.assertEqual(o.bytes()[n:],b'\xab'*19)
        self.assertEqual(d.lib.pc_word_completion_reset(t.ptr,t.size,m.ptr,m.size,2),0)
        self.assertEqual(t.bytes()[256:],bytes(TRACKER_BYTES-256))
        bad=Buffer(b'\xff'*4097)
        n=d.lib.pc_word_completion_complete(t.ptr,t.size,m.ptr,m.size,2,0,bad.ptr,bad.size,o.ptr,o.size)
        self.assertLess(n,0x80000000);self.assertIsNone(parse_tracker(o.bytes()[:n])['last']['overflow'])
        before=(t.bytes(),m.bytes(),o.bytes())
        self.assertEqual(d.lib.pc_word_completion_complete(t.ptr,t.size,m.ptr,m.size,2,2,bad.ptr,bad.size,o.ptr,o.size),ARGUMENT)
        self.assertEqual(d.lib.pc_word_completion_complete(t.ptr,t.size,m.ptr,m.size,1,2,bad.ptr,bad.size,o.ptr,o.size),STALE)
        self.assertEqual(before,(t.bytes(),m.bytes(),o.bytes()))
        for b in (p,t,m,q,o,bad):b.assert_canaries()

if __name__=='__main__':unittest.main()
