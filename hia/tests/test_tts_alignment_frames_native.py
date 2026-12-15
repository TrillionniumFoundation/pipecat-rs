"""Original mapper differential, shared native IDs, atomicity and lifetime gates."""
from __future__ import annotations
import copy,ctypes as C,gzip,hashlib,json,os,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT
from tts_alignment_frames_native_support import *
from tts_alignment_frames_cases import event,cases,wire
import tts_alignment_frames_build_oracle as original

HERE=Path(__file__).resolve().parent
MAX=2**64-1
def address(buffer,offset):return C.c_void_p(buffer.ptr.value+offset)
def alter(buffer,at,value):C.memmove(address(buffer,at),struct.pack('<Q',value),8)
def fixture():return original.validate_fixture(json.loads(gzip.decompress((HERE/'data/tts_alignment_frames_original.json.gz').read_bytes())))
def projection(value,keys):
    result={k:v for k,v in value.items() if k not in ('identities','execution')}
    result['execution']={k:value['execution'][k] for k in keys}
    return result

class TtsAlignmentFramesNative(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.d=FramesDriver()

    def test_01_every_direct_original_trace_frame_and_allocation_witness(self):
        data=fixture();fresh_path=os.environ.get('PIPECAT_TTS_ALIGNMENT_FRAMES_ORACLE')
        library=original.load(fresh_path) if fresh_path else None
        actual_rows=[];d=FramesDriver();allocated=0;errors=0
        for (label,case),observation in zip(cases(),data['observations'],strict=True):
            expected=observation['result']
            if library:self.assertEqual(original.observe(library,wire(case)),expected,label)
            actual=d.direct(case,expected['identities'])
            self.assertEqual(actual,projection(expected,actual['execution']),label)
            allocated+=actual['execution']['allocated_frames'];errors+=sum(not x['ok'] for x in actual.get('batches',[]))
            actual_rows.append([label,actual])
        self.assertEqual((len(actual_rows),d.calls,d.events,d.frames,allocated,errors),(764,1787,5064,4468,4760,66))
        print(json.dumps(dict(tts_frames_direct='PASS',traces=len(actual_rows),fresh_original=bool(library),native_batches=d.calls,
            events=d.events,frames=d.frames,allocated=allocated,semantic_errors=errors,
            observations_sha256=hashlib.sha256(json.dumps(actual_rows,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest())),flush=True)

    def test_02_every_observed_aggregate_frame_exact_metadata_and_discarded_id(self):
        import tts_alignment_aggregate_build_oracle as aggregate
        from tts_alignment_aggregate_cases import cases as aggregate_cases
        data=aggregate.validate_fixture(json.loads(gzip.decompress((HERE/'data/tts_alignment_aggregate_original.json.gz').read_bytes())))
        d=FramesDriver();traces=0;constructors=0;allocated=0;errors=0;observations=[]
        for (label,case),row in zip(aggregate_cases(),data['observations'],strict=True):
            result=row['result']
            if not result['ok'] and result['phase']=='alignment_new':continue
            identity=d.identity();owner=d.issue(identity)
            status,mapper=d.new(identity,(owner,case['generation'],0),name=case['context_id'],append=case['append'],max_anchors=case['max_anchors']);constructors+=1
            if not result['ok']:
                self.assertEqual(SEMANTIC.get(status),result['error'],label);observations.append([label,status]);continue
            self.assertEqual(status,0,label);traces+=1
            for step in result['steps']:
                if 'events' not in step or step['op'] in ('boundary','snapshot','cancel'):continue
                status,frames,_=d.convert(mapper,identity,[aggregate_event(e,owner) for e in step['events']])
                if step['ok']:
                    self.assertEqual(status,0,(label,step['op']));self.assertEqual(frames,step['frames'],(label,step['op']))
                else:self.assertEqual(SEMANTIC.get(status),step['error'],label);errors+=1
            used=u64(identity.bytes(),32)-1;self.assertEqual(used,result['execution']['allocated_frames'],label)
            allocated+=used;observations.append([label,used])
        self.assertEqual((traces,constructors,d.calls,d.events,d.frames,allocated,errors),(558,561,5096,6434,5237,5238,1))
        print(json.dumps(dict(tts_frames_aggregate='PASS',traces=traces,constructors=constructors,native_batches=d.calls,
            events=d.events,frames=d.frames,allocated=allocated,mapper_errors=errors,
            observations_sha256=hashlib.sha256(json.dumps(observations,sort_keys=True,separators=(',',':')).encode()).hexdigest())),flush=True)

    def test_03_retained_original_outputs_inputs_and_execution_are_bound(self):
        data=fixture();mutations=[]
        forged=copy.deepcopy(data);forged['observations'][0]['input_sha256']='0'*64;mutations.append(forged)
        forged=copy.deepcopy(data);forged['observations'].pop();mutations.append(forged)
        forged=copy.deepcopy(data)
        for row in forged['observations']:
            found=next((b for b in row['result'].get('batches',[]) if b.get('frames')),None)
            if found:found['frames'][0]['payload']['context_id']='forged-context';break
        mutations.append(forged)
        forged=copy.deepcopy(data);forged['observations'][1]['result']['execution']['allocated_frames']+=1;mutations.append(forged)
        forged=copy.deepcopy(data);forged['receipt']['execution']['observations_sha256']='0'*64;mutations.append(forged)
        for i,forged in enumerate(mutations):
            with self.assertRaises((ValueError,AssertionError),msg=str(i)):original.validate_fixture(forged)

    def test_04_native_singleton_owner_issuance_and_frame_name_wrapping(self):
        d=self.d;identity=d.identity();self.assertEqual([d.issue(identity) for _ in range(3)],[0,1,2])
        before=identity.bytes();self.assertEqual(d.identities.pc_tts_frame_identity_init(identity.ptr,identity.size),ERRORS['BAD_STATE']);self.assertEqual(identity.bytes(),before)
        status,mapper=d.new(identity,(0,7,0));self.assertEqual(status,0)
        alter(identity,32,MAX)
        for at in (40,48,56,64):alter(identity,at,MAX)
        def e(kind,segment=0):return event(kind,context=(0,7,0),segment=(0,7,segment))
        status,frames,_=d.convert(mapper,identity,[e('promoted'),e('promoted',1),e('word'),e('word',1),e('progress'),e('progress',1),e('unmatched'),e('unmatched')])
        self.assertEqual(status,0);self.assertEqual([f['id'] for f in frames],[MAX,0,1,2,3,4,5,6])
        self.assertEqual([f['name_index'] for f in frames],[MAX,0]*4)
        self.assertEqual([f['metadata'].get('segment_id') for f in frames[2:4]],[MAX,0])
        self.assertEqual([f['payload']['segment_id'] for f in frames[4:6]],[MAX,0])
        self.assertEqual(u64(identity.bytes(),32),7)
        self.assertEqual([u64(identity.bytes(),at) for at in (40,48,56,64)],[1,1,1,1])
        # Synthetic internal-state boundary control: original owner issuance is
        # checked, whereas original release Frame/name issuance wraps. This does
        # not claim to execute 2**64 original Rust allocations.
        alter(identity,24,MAX);before=identity.bytes();out=Buffer(8,fill=0xb2)
        for capacity in (0,8):
            self.assertEqual(d.identities.pc_tts_frame_identity_issue_context(identity.ptr,identity.size,out.ptr,capacity),ERRORS['IDENTITY_EXHAUSTED'])
            self.assertEqual(identity.bytes(),before);self.assertEqual(out.bytes(),b'\xb2'*8)
        for b in (mapper,identity,out):b.assert_canaries()

    def test_05_semantic_retirement_priority_and_noallocation_retirement(self):
        d=self.d;identity=d.identity();owner=d.issue(identity);_,mapper=d.new(identity,(owner,7,0))
        def e(kind,segment=0,**kw):return event(kind,context=(owner,7,0),segment=(owner,7,segment),**kw)
        self.assertEqual(d.convert(mapper,identity,[e('promoted'),e('word')])[0],0)
        # UnknownContext returns before removing the pending completed anchor.
        status,_,_=d.convert(mapper,identity,[e('word',complete=True),dict(e('progress'),context=(owner,8,0))])
        self.assertEqual(status,ERRORS['UNKNOWN_CONTEXT']);self.assertEqual(u64(mapper.bytes(),88),1)
        self.assertEqual(u64(identity.bytes(),32),4)
        # Duplicate insertion consumes a Frame/name and replaces the anchor but
        # preserves its source-part bit, exactly as original HashMap::insert.
        status,_,_=d.convert(mapper,identity,[e('promoted')]);self.assertEqual(status,ERRORS['UNKNOWN_SEGMENT'])
        anchor=u64(mapper.bytes(),80);self.assertEqual(u64(mapper.bytes(),anchor+24),4);self.assertEqual(u64(mapper.bytes(),anchor+32),1)
        status,frames,_=d.convert(mapper,identity,[e('word')]);self.assertEqual(status,0)
        self.assertEqual(frames[0]['metadata']['segment_id'],4);self.assertTrue(frames[0]['payload']['text']['includes_inter_frame_spaces'])
        status,frames,_=d.convert(mapper,identity,[e('word',complete=True),e('progress',evidence='Resynchronized'),e('progress')])
        self.assertEqual(status,0);self.assertEqual(len(frames),2);self.assertEqual(u64(mapper.bytes(),88),0)
        used=u64(mapper.bytes(),8);self.assertEqual(mapper.bytes()[used:used+40],bytes(40))
        # Unknown non-provider progress is ignored after the context check.
        status,frames,_=d.convert(mapper,identity,[e('progress',19,evidence='AlreadyComplete')]);self.assertEqual((status,frames),(0,[]))
        self.assertEqual(d.convert(mapper,identity,[e('promoted',1),e('promoted',2)])[0],0)
        before=mapper.bytes();base=u64(before,80);old=u64(before,8);counter=identity.bytes()
        self.assertEqual(d.lib.pc_tts_alignment_frames_retire(mapper.ptr,mapper.size),0)
        self.assertEqual(u64(mapper.bytes(),8),base);self.assertEqual(u64(mapper.bytes(),88),0)
        self.assertEqual(mapper.bytes()[base:old],bytes(old-base));self.assertEqual(mapper.bytes()[old:],before[old:]);self.assertEqual(identity.bytes(),counter)
        self.assertEqual(d.lib.pc_tts_alignment_frames_validate(mapper.ptr,mapper.size,identity.ptr,identity.size),0)
        self.assertEqual(d.lib.pc_tts_alignment_frames_clear(mapper.ptr,mapper.size),0)
        self.assertEqual(mapper.bytes()[:base],bytes(base));self.assertEqual(mapper.bytes()[old:],before[old:])
        self.assertEqual(d.lib.pc_tts_alignment_frames_validate(mapper.ptr,mapper.size,identity.ptr,identity.size),ERRORS['BAD_STATE'])

    def test_06_output_capacity_typed_admission_and_exact_byte_profile(self):
        d=self.d;identity=d.identity();owner=d.issue(identity);_,mapper=d.new(identity,(owner,7,0),max_anchors=MAX)
        eventrow=event('promoted',context=(owner,7,0),segment=(owner,7,0));rows,pool=encode_events([eventrow])
        initial=(mapper.bytes(),identity.bytes())
        status,_,buffers=d.convert(mapper,identity,[eventrow]);self.assertEqual(status,0)
        rowneed=u64(buffers[2].bytes(),8);poolneed=u64(buffers[2].bytes(),32)
        def raw_call(rowbytes,poolbytes,expected,*,rc=4096,pc=4096,mc=None):
            mr=initial[0] if mc is None else initial[0][:mc]
            states=[Buffer(mr),Buffer(initial[1])];outputs=[Buffer(rc,fill=0xa3),Buffer(pc,fill=0xc7)]
            inputs=[Buffer(rowbytes),Buffer(poolbytes)];allbuffers=states+inputs+outputs
            before=[b.bytes() for b in allbuffers]
            args=[n for b in allbuffers for n in (b.ptr,b.size)]
            result=d.lib.pc_tts_alignment_frames_convert(*args);self.assertEqual(result,expected)
            for b in allbuffers:b.assert_canaries()
            if result:self.assertEqual([b.bytes() for b in allbuffers],before)
            else:
                self.assertEqual(inputs[0].bytes(),rowbytes);self.assertEqual(inputs[1].bytes(),poolbytes)
            return allbuffers
        raw_call(rows,pool,0,rc=rowneed,pc=poolneed)
        for rc,pc in ((rowneed-1,poolneed),(rowneed,poolneed-1),(0,poolneed),(rowneed,0)):
            raw_call(rows,pool,ERRORS['SMALL'],rc=rc,pc=pc)
        raw_call(rows,pool,ERRORS['SMALL'],mc=u64(initial[0],8))
        for size in range(64):raw_call(rows[:size],pool,ERRORS['BAD_INPUT'])
        changes=[(0,0),(8,len(rows)+1),(24,383),(32,len(pool)+1),(40,2),(48,1),(56,1),
            (64,6),(64+32,0),(64+72,2),(64+96,2),(64+104,1),(64+336,0),(64+344,0),(64+368,1),
            (64+208,MAX),(64+216,MAX),(64+320,len(pool)),(64+328,len(pool)+1)]
        for at,value in changes:
            bad=bytearray(rows);put(bad,at,value);raw_call(bad,pool,ERRORS['BAD_INPUT'])
        bad=bytearray(rows[:64]);put(bad,16,(MAX_EXTENT-64)//384+1);raw_call(bad,b'',ERRORS['PROFILE'])
        badpool=bytearray(pool);badpool[u64(rows,64+208)]=0xff;raw_call(rows,badpool,ERRORS['BAD_INPUT'])
        # Unreferenced bytes are opaque, including non-UTF8. Fill the complete
        # event prefix so exact output capacity succeeds and one byte over
        # refuses as an explicit native profile, with the counter rolled back.
        extra=poolneed-len(pool)
        for delta,status in ((0,0),(1,ERRORS['PROFILE'])):
            padded=pool+b'\xff'*(MAX_EXTENT-extra+delta-len(pool));large=bytearray(rows);put(large,32,len(padded))
            allbuffers=raw_call(large,padded,status,rc=rowneed,pc=MAX_EXTENT)
            if not status:
                self.assertEqual(u64(allbuffers[4].bytes(),32),MAX_EXTENT)
                self.assertEqual(allbuffers[5].bytes()[:len(padded)],padded)
        # A synthetic canonical bank near the byte bound proves the anchor
        # count is not silently capped at the default 256.
        base=u64(initial[0],80);count=(MAX_EXTENT-base)//40
        packed=bytearray(initial[0][:base])+bytearray(count*40)
        put(packed,8,len(packed));put(packed,88,count)
        for i in range(count):struct.pack_into('<5Q',packed,base+i*40,owner,7,i,i+1,i%2)
        m=Buffer(packed);identity=Buffer(initial[1]);self.assertEqual(d.lib.pc_tts_alignment_frames_validate(m.ptr,m.size,identity.ptr,identity.size),0)
        status,_,_=d.convert(m,identity,[dict(eventrow,segment=(owner,7,count))]);self.assertEqual(status,ERRORS['PROFILE'])
        self.assertEqual(m.bytes(),packed);self.assertEqual(identity.bytes(),initial[1])
        print(json.dumps(dict(tts_frames_byte_profile='PASS',maximum_extent=MAX_EXTENT,synthetic_live_anchors=count,
            original_default_anchors=256,output_exact_bytes=MAX_EXTENT)),flush=True)

    def test_07_borrowed_extent_null_overflow_alias_and_unaligned_views(self):
        d=self.d;identity=d.identity();owner=d.issue(identity);_,mapper=d.new(identity,(owner,7,0))
        rows,pool=encode_events([event('promoted',context=(owner,7,0),segment=(owner,7,0))])
        er,ep=Buffer(rows),Buffer(pool);fr,fp=Buffer(1024,fill=0xa7),Buffer(1024,fill=0xb8)
        buffers=[mapper,identity,er,ep,fr,fp];before=[b.bytes() for b in buffers]
        for pointer,size,code in [(mapper.ptr,MAX_EXTENT+1,1<<32),(None,mapper.size,2<<32),(C.c_void_p(MAX-7),16,3<<32)]:
            self.assertEqual(d.lib.pc_tts_alignment_frames_validate(pointer,size,identity.ptr,identity.size),code)
        self.assertEqual(d.lib.pc_tts_alignment_frames_validate(None,0,identity.ptr,identity.size),ERRORS['BAD_STATE'])
        for pointer,size,code in [(identity.ptr,MAX_EXTENT+1,1<<32),(None,80,2<<32),(C.c_void_p(MAX-7),16,3<<32)]:
            self.assertEqual(d.identities.pc_tts_frame_identity_validate(pointer,size),code)
        for dest in (0,1,2,3,5):
            args=[n for b in buffers for n in (b.ptr,b.size)];args[8:10]=[buffers[dest].ptr,buffers[dest].size]
            self.assertEqual(d.lib.pc_tts_alignment_frames_convert(*args),4<<32)
        self.assertEqual([b.bytes() for b in buffers],before)
        shifted=[Buffer(bytes([0x51+i])+b.bytes()+bytes([0x71+i])) for i,b in enumerate(buffers)]
        args=[n for b,old in zip(shifted,buffers,strict=True) for n in (address(b,1),old.size)]
        self.assertEqual(d.lib.pc_tts_alignment_frames_convert(*args),0)
        frames=decode_frames(shifted[4].bytes()[1:-1],shifted[5].bytes()[1:-1]);self.assertEqual(len(frames),1);self.assertEqual(frames[0]['id'],1)
        self.assertEqual(d.lib.pc_tts_alignment_frames_validate(address(shifted[0],1),mapper.size,address(shifted[1],1),identity.size),0)
        for i,b in enumerate(shifted):
            self.assertEqual(b.bytes()[0],0x51+i);self.assertEqual(b.bytes()[-1],0x71+i);b.assert_canaries()

    def test_08_all_five_real_owner_faults_erase_and_rollback(self):
        from word_completion_ownership import ALLOCATOR_C
        with tempfile.TemporaryDirectory(prefix='tts-frames-owner-') as folder:
            directory=Path(folder);source=directory/'probe.c';library=directory/'probe.so';source.write_text(ALLOCATOR_C)
            subprocess.run([os.environ.get('CC','cc'),'-shared','-fPIC','-O2','-fno-builtin','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],check=True,capture_output=True,text=True)
            result=subprocess.run([sys.executable,'-B',str(HERE/'tts_alignment_frames_ownership.py')],env=dict(os.environ,LD_PRELOAD=str(library)),capture_output=True,text=True,timeout=120)
            self.assertEqual(result.returncode,0,result.stdout+result.stderr);report=json.loads(result.stdout)
            self.assertEqual(report['status'],'PASS');self.assertEqual(report['calls'],89);self.assertEqual(report['faults'],55)
            self.assertEqual(report['noallocation_calls'],12);self.assertEqual(report['dirty_frees'],0)
            print(json.dumps(dict(tts_frames_owners=report),sort_keys=True),flush=True)

    def test_09_direct_machine_code_deterministic_authors_and_fixed_profile(self):
        hepta=os.environ.get('PIPECAT_HEPTA_ROOT')
        if not hepta:raise RuntimeError('PIPECAT_HEPTA_ROOT required for deterministic author checks')
        for module,functions,lines in [('tts_frame_identity',11,246),('tts_alignment_frames',63,4071)]:
            result=subprocess.run([sys.executable,'-B',str(HIA_ROOT/'text'/('generate_'+module+'.py')),'--hepta',hepta,'--check'],capture_output=True,text=True,timeout=120)
            self.assertEqual(result.returncode,0,result.stdout+result.stderr);budget=json.loads(result.stdout)
            self.assertEqual((budget['closure_functions'],budget['closure_lines']),(functions,lines));self.assertLessEqual(budget['max_block_parameters'],16)
        for library in (self.d.lib,self.d.identities):
            receipt=library.hia_receipt;self.assertEqual(receipt['status'],'NATIVE_EMITTED')
            claims=receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
            for key in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used'):self.assertFalse(claims[key])
            symbols=subprocess.run(['nm','-D','--undefined-only',str(library.hia_artifact)],capture_output=True,text=True,check=True).stdout
            self.assertLessEqual({line.split()[-1].split('@')[0] for line in symbols.splitlines() if line.split()},
                {'abort','calloc','malloc','free','memcpy','memmove','memset'})

if __name__=='__main__':unittest.main()
