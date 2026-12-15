"""Native compact tracker-bank continuation, state, atomicity, and ownership gates."""
from __future__ import annotations
import ctypes as C,gzip,hashlib,json,os,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT
import word_completion_build_oracle as original
from word_completion_cases import cases
from word_completion_native_support import TRACKER_BYTES,MAP_BYTES,OUTPUT_BYTES
from word_completion_bank_native_support import BankDriver,BANK,PAIR,MISSING,SMALL,ALLOC,PROFILE,LIMIT,u64,records

HERE=Path(__file__).resolve().parent
def address(b,n=0):return C.c_void_p(b.ptr.value+n)
def compact_record(key,t,m):
    tl=u64(t,8);mf=u64(m,8);ml=u64(m,256)+u64(m,224)
    return struct.pack('<4Q',key,tl,ml,mf)+t[:tl]+m[:ml]
def layout(items):
    parts=[compact_record(k,*items[k]) for k in sorted(items)]
    return struct.pack('<4Q',0x31424357,32+sum(map(len,parts)),len(parts),1)+b''.join(parts)

class WordCompletionBankNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.d=BankDriver()

    def test_01_every_original_trace_continues_after_every_exact_state_roundtrip(self):
        d=self.d
        fixture=original.validate_fixture(json.loads(gzip.decompress((HERE/'data/word_completion_original.json.gz').read_bytes())))
        live=original.load(os.environ['PIPECAT_WORD_COMPLETION_ORACLE']) if os.environ.get('PIPECAT_WORD_COMPLETION_ORACLE') else None
        start=d.roundtrips
        for (label,case),control in zip(cases(),fixture['observations'],strict=True):
            with self.subTest(label=label):
                value=d.observe(case)
                self.assertEqual(value,control['result'])
                if live:self.assertEqual(value,original.observe(live,case))
        expected=sum(1+len(row['result']['events']) for row in fixture['observations'] if row['result']['ok'])
        self.assertEqual(d.roundtrips-start,expected)
        print(json.dumps(dict(word_completion_bank_original_traces=len(fixture['observations']),
            events=fixture['receipt']['execution']['retained_events'],
            snapshots=fixture['receipt']['execution']['retained_snapshots'],
            exact_owned_roundtrips=expected,fresh_original=bool(live),
            observations_sha256=fixture['receipt']['execution']['observations_sha256'])),flush=True)

    def test_02_all_256_default_slots_sorted_replacements_and_retirement(self):
        d=self.d
        rc,t,m,_=d.tracker.create(dict(generation=7,tts='hello world',llm='hello world',events=[]))
        self.assertEqual(rc,0);small=(t.bytes(),m.bytes())
        self.assertLess(d.tracker.event(t,m,dict(op='complete',generation=7,overflow=' next '))[0],0x80000000)
        large=(t.bytes(),m.bytes())
        self.assertGreater(len(compact_record(0,*large)),len(compact_record(0,*small)))
        bank=d.init();items={};expected=bytearray(bank.bytes());maximum=32
        def check():
            nonlocal maximum,expected
            raw=layout(items);old=u64(expected,8)
            expected[:len(raw)]=raw
            if len(raw)<old:expected[len(raw):old]=bytes(old-len(raw))
            maximum=max(maximum,len(raw))
            self.assertEqual(bank.bytes(),bytes(expected))
            self.assertEqual([r['key'] for r in records(bank.bytes())],sorted(items))
            self.assertEqual(d.lib.pc_word_completion_bank_used(bank.ptr,bank.size),len(raw))
            self.assertEqual(bank.bytes()[maximum:],b'\xa9'*(bank.size-maximum))
            bank.assert_canaries()
        keys=[*range(255),2**64-1]
        for key in reversed(keys):
            tt,mm=map(Buffer,small);before=(tt.bytes(),mm.bytes())
            self.assertEqual(d.put(bank,key,tt,mm),0);items[key]=small;check()
            self.assertEqual((tt.bytes(),mm.bytes()),before)
        self.assertEqual(len(items),256);self.assertLess(u64(bank.bytes(),8),256*1024)
        for key in (0,128,2**64-1):
            for state in (large,small,large):
                tt,mm=map(Buffer,state);self.assertEqual(d.put(bank,key,tt,mm),0)
                items[key]=state;check()
                rc,ut,um=d.unpack(bank,key);self.assertEqual(rc,0)
                self.assertEqual(ut.bytes()[:TRACKER_BYTES],state[0][:TRACKER_BYTES])
                self.assertEqual(um.bytes()[:u64(state[1],8)],state[1][:u64(state[1],8)])
        for key in [*range(0,255,4),2**64-1]:
            self.assertEqual(d.lib.pc_word_completion_bank_remove(bank.ptr,bank.size,key),0)
            del items[key];check()
        before=bank.bytes();self.assertEqual(d.lib.pc_word_completion_bank_remove(bank.ptr,bank.size,2**64-1),MISSING)
        self.assertEqual(bank.bytes(),before)
        used=u64(bank.bytes(),8);self.assertEqual(d.lib.pc_word_completion_bank_clear(bank.ptr,bank.size),0)
        self.assertEqual(bank.bytes()[:used],bytes(used));self.assertEqual(bank.bytes()[used:],before[used:])
        self.assertEqual(d.lib.pc_word_completion_bank_validate(bank.ptr,bank.size),BANK)

    def test_03_whole_bank_validation_and_noncanonical_omitted_bytes_refuse_atomically(self):
        d=self.d;rc,t,m,_=d.tracker.create(dict(generation=5,tts='é café',llm='é café',events=[]));self.assertEqual(rc,0)
        self.assertLess(d.tracker.event(t,m,dict(op='add',generation=5,word='é'))[0],0x80000000)
        base=d.init()
        for key in (1,2,3):self.assertEqual(d.put(base,key,t,m),0)
        raw=base.bytes();row=records(raw)[-1];at=row['at'];tb=at+32;mb=tb+row['t_used']
        mutations=[]
        for off,value in [(0,0),(8,31),(8,LIMIT+1),(8,2**64-1),(16,2**64-1),(24,0),
            (at,2),(at+8,255),(at+8,TRACKER_BYTES+1),(at+16,287),(at+16,row['m_full']+1),
            (at+24,MAP_BYTES+1),(tb,0),(tb+8,row['t_used']+1),(mb,0),(mb+8,row['m_full']+1),
            (mb+256,0),(mb+256,row['m_keep']+1),(mb+224,2**64-1)]:
            altered=bytearray(raw);struct.pack_into('<Q',altered,off,value);mutations.append((altered,BANK))
        for off,value in [(tb+24,2),(tb+32,65537),(tb+136,65537),(tb+160,4),
            (mb+72,4097),(mb+104,4097),(mb+160,4097),(mb+168,65537)]:
            altered=bytearray(raw);struct.pack_into('<Q',altered,off,value);mutations.append((altered,PAIR))
        altered=bytearray(raw);altered[tb+256]=0xff;mutations.append((altered,PAIR))
        mutations.extend([(b'',BANK),(raw[:31],BANK),(raw[:u64(raw,8)-1],BANK)])
        for changed,expected in mutations:
            bank=Buffer(changed);before=bank.bytes();ot=Buffer(TRACKER_BYTES,fill=0x71);om=Buffer(MAP_BYTES,fill=0x93)
            self.assertEqual(d.lib.pc_word_completion_bank_validate(bank.ptr,bank.size),expected)
            self.assertEqual(d.lib.pc_word_completion_bank_used(bank.ptr,bank.size),expected)
            self.assertEqual(d.put(bank,9,t,m),expected)
            self.assertEqual(d.lib.pc_word_completion_bank_unpack(bank.ptr,bank.size,1,ot.ptr,ot.size,om.ptr,om.size),expected)
            self.assertEqual(d.lib.pc_word_completion_bank_remove(bank.ptr,bank.size,1),expected)
            self.assertEqual(bank.bytes(),before);self.assertEqual(ot.bytes(),b'\x71'*ot.size);self.assertEqual(om.bytes(),b'\x93'*om.size)
            self.assertEqual(d.lib.pc_word_completion_bank_clear(bank.ptr,bank.size),BANK if expected==BANK else 0)
            if expected==BANK:self.assertEqual(bank.bytes(),before)
            else:self.assertEqual(bank.bytes()[:u64(before,8)],bytes(u64(before,8)))
            for x in (bank,ot,om):x.assert_canaries()
        for which,off in [(0,TRACKER_BYTES-1),(1,u64(m.bytes(),8)-1)]:
            state=[bytearray(t.bytes()),bytearray(m.bytes())];state[which][off]=9;tt,mm=map(Buffer,state)
            # The original qualified validator ignores these padding bytes;
            # this exact-state bank explicitly requires zero before omitting them.
            out=Buffer(OUTPUT_BYTES)
            self.assertLess(d.tracker.lib.pc_word_completion_snapshot(tt.ptr,tt.size,mm.ptr,mm.size,out.ptr,out.size),0x80000000)
            before=base.bytes();self.assertEqual(d.put(base,4,tt,mm),PAIR);self.assertEqual(base.bytes(),before)

    def test_04_capacity_byte_profile_and_preflight_are_atomic(self):
        d=self.d;rc,t,m,_=d.tracker.create(dict(generation=1,tts='hello',events=[]));self.assertEqual(rc,0)
        for n in (0,31):
            b=Buffer(n,fill=0x81);self.assertEqual(d.lib.pc_word_completion_bank_init(b.ptr,b.size),SMALL)
            self.assertEqual(b.bytes(),b'\x81'*n);b.assert_canaries()
        b=d.init();self.assertEqual(d.put(b,1,t,m),0);used=u64(b.bytes(),8)
        exact=Buffer(b.bytes()[:used]);before=exact.bytes()
        self.assertEqual(d.put(exact,2,t,m),SMALL);self.assertEqual(exact.bytes(),before)
        for tc,mc in [(0,MAP_BYTES),(TRACKER_BYTES-1,MAP_BYTES),(TRACKER_BYTES,0),(TRACKER_BYTES,u64(m.bytes(),8)-1)]:
            rc,tt,mm=d.unpack(b,1,tc,mc);self.assertEqual(rc,SMALL)
            self.assertEqual(tt.bytes(),b'\x71'*tc);self.assertEqual(mm.bytes(),b'\x93'*mc)
        self.assertEqual(d.unpack(b,999,0,0)[0],MISSING)
        before=b.bytes();self.assertEqual(d.lib.pc_word_completion_bank_remove(b.ptr,b.size,999),MISSING);self.assertEqual(b.bytes(),before)
        rc,large_t,large_m,_=d.tracker.create(dict(generation=9,tts='x'*65536,display='x'*65536,llm='x'*65536,events=[]))
        self.assertEqual(rc,0)
        b=d.init();count=0;one=len(compact_record(0,large_t.bytes(),large_m.bytes()))
        while True:
            before=b.bytes();rc=d.put(b,count,large_t,large_m)
            if rc:break
            count+=1;self.assertLess(count,16)
        self.assertEqual(rc,PROFILE);self.assertEqual(b.bytes(),before)
        self.assertEqual(32+count*one,u64(before,8));self.assertLessEqual(u64(before,8),LIMIT)
        self.assertGreater(32+(count+1)*one,LIMIT);self.assertEqual(d.lib.pc_word_completion_bank_validate(b.ptr,b.size),0)
        self.assertEqual(d.lib.pc_word_completion_bank_remove(b.ptr,b.size,0),0);self.assertEqual(d.put(b,count,large_t,large_m),0)
        rc,edge_t,edge_m,_=d.tracker.create(dict(generation=10,tts='y'*20521,display='y'*20521,llm='y'*20521,events=[]))
        self.assertEqual(rc,0)
        self.assertEqual(32+count*one+len(compact_record(count+1,edge_t.bytes(),edge_m.bytes())),LIMIT)
        self.assertEqual(d.put(b,count+1,edge_t,edge_m),0)
        self.assertEqual(d.lib.pc_word_completion_bank_used(b.ptr,b.size),LIMIT)
        before=b.bytes()
        self.assertEqual(d.put(b,count+2,t,m),PROFILE)
        self.assertEqual(d.put(b,count+1,large_t,large_m),PROFILE)
        self.assertEqual(b.bytes(),before)
        print(json.dumps(dict(word_completion_bank_large_record_bytes=one,records_before_byte_profile=count,
            default_slot_count_unchanged=256,exact_byte_boundary=LIMIT,profile_code=hex(PROFILE))),flush=True)

    def test_05_borrowed_abi_and_unaligned_exact_roundtrips(self):
        d=self.d;rc,t,m,_=d.tracker.create(dict(generation=8,tts='你好 café',llm='你好 café',events=[]));self.assertEqual(rc,0)
        b=d.init();self.assertEqual(d.put(b,4,t,m),0);ot=Buffer(TRACKER_BYTES);om=Buffer(MAP_BYTES)
        before=(b.bytes(),t.bytes(),m.bytes(),ot.bytes(),om.bytes())
        for pointer,size,expected in [(b.ptr,LIMIT+1,1<<32),(None,b.size,2<<32),(C.c_void_p(2**64-8),16,3<<32)]:
            self.assertEqual(d.lib.pc_word_completion_bank_validate(pointer,size),expected)
        self.assertEqual(d.lib.pc_word_completion_bank_validate(None,0),BANK)
        self.assertEqual(d.lib.pc_word_completion_bank_init(None,0),SMALL)
        self.assertEqual(d.lib.pc_word_completion_bank_put(b.ptr,b.size,1,b.ptr,b.size,m.ptr,m.size),4<<32)
        self.assertEqual(d.lib.pc_word_completion_bank_unpack(b.ptr,b.size,4,b.ptr,b.size,om.ptr,om.size),4<<32)
        self.assertEqual(d.lib.pc_word_completion_bank_unpack(b.ptr,b.size,4,ot.ptr,ot.size,ot.ptr,ot.size),4<<32)
        self.assertEqual(before,(b.bytes(),t.bytes(),m.bytes(),ot.bytes(),om.bytes()))
        bb=Buffer(b'\x41'+b.bytes()+b'\x42');tt=Buffer(b'\x51'+t.bytes()+b'\x52');mm=Buffer(b'\x61'+m.bytes()+b'\x62')
        self.assertEqual(d.lib.pc_word_completion_bank_put(address(bb,1),b.size,5,address(tt,1),t.size,address(mm,1),m.size),0)
        out_t=Buffer(TRACKER_BYTES+2,fill=0x73);out_m=Buffer(MAP_BYTES+2,fill=0x94)
        self.assertEqual(d.lib.pc_word_completion_bank_unpack(address(bb,1),b.size,5,address(out_t,1),TRACKER_BYTES,address(out_m,1),MAP_BYTES),0)
        self.assertEqual(out_t.bytes()[1:-1],t.bytes());owned=u64(m.bytes(),8)
        self.assertEqual(out_m.bytes()[1:1+owned],m.bytes()[:owned])
        self.assertEqual(out_m.bytes()[1+owned:-1],b'\x94'*(MAP_BYTES-owned))
        for x,first,last in [(bb,0x41,0x42),(tt,0x51,0x52),(mm,0x61,0x62),(out_t,0x73,0x73),(out_m,0x94,0x94)]:
            self.assertEqual(x.bytes()[0],first);self.assertEqual(x.bytes()[-1],last);x.assert_canaries()

    def test_06_every_real_allocator_fault_erases_owners_and_preserves_outputs(self):
        from word_completion_ownership import ALLOCATOR_C
        with tempfile.TemporaryDirectory(prefix='word-completion-bank-owner-') as directory:
            directory=Path(directory);source=directory/'probe.c';library=directory/'probe.so';source.write_text(ALLOCATOR_C)
            subprocess.run([os.environ.get('CC','cc'),'-shared','-fPIC','-O2','-fno-builtin','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],capture_output=True,text=True,check=True)
            p=subprocess.run([sys.executable,'-B',str(HERE/'word_completion_bank_ownership.py')],env=dict(os.environ,LD_PRELOAD=str(library)),capture_output=True,text=True,timeout=120)
            self.assertEqual(p.returncode,0,p.stdout+p.stderr);evidence=json.loads(p.stdout)
            self.assertEqual(evidence['status'],'PASS');self.assertEqual(evidence['dirty_frees'],0)
            self.assertGreaterEqual(evidence['faults'],16);self.assertGreaterEqual(evidence['noallocation_calls'],6)
            print(json.dumps(evidence,sort_keys=True),flush=True)

    def test_07_direct_machine_code_unchanged_dependencies_and_deterministic_author(self):
        receipt=self.d.lib.hia_receipt
        self.assertEqual(receipt['status'],'NATIVE_EMITTED')
        claims=receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
        for key in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used'):self.assertFalse(claims[key])
        hepta=os.environ.get('PIPECAT_HEPTA_ROOT')
        if not hepta:raise RuntimeError('PIPECAT_HEPTA_ROOT required for deterministic author check')
        p=subprocess.run([sys.executable,'-B',str(HIA_ROOT/'text/generate_word_completion_bank.py'),'--hepta',hepta,'--check'],capture_output=True,text=True,timeout=120)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr);budget=json.loads(p.stdout)
        self.assertEqual(budget['closure_functions'],143);self.assertEqual(budget['closure_lines'],15319)
        self.assertEqual(budget['module_functions'],18);self.assertFalse(budget['cold_128_function_profile'])
        self.assertLessEqual(budget['max_block_parameters'],16)
        symbols=subprocess.run(['nm','-D','--undefined-only',str(self.d.lib.hia_artifact)],capture_output=True,text=True,check=True).stdout
        names={line.split()[-1].split('@')[0] for line in symbols.splitlines() if line.split()}
        self.assertLessEqual(names,{'abort','calloc','malloc','free','memcpy','memmove','memset'})

if __name__=='__main__':unittest.main()
