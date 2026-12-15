"""Actual original aggregate traces, transactional native owners and ABI guards."""
from __future__ import annotations
import copy,ctypes as C,gzip,hashlib,itertools,json,os,shutil,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT
import tts_alignment_aggregate_build_oracle as original
from tts_alignment_aggregate_cases import DEFAULT,cases,register,word,start,finish,skip,simple
from tts_alignment_aggregate_wire import Driver,MAX,FILL,L,F,ERROR_NAMES,packet,args,u64,set64
HERE=Path(__file__).resolve().parent
FIXTURE=HERE/'data/tts_alignment_aggregate_original.json.gz'
def fixture():return original.validate_fixture(json.loads(gzip.decompress(FIXTURE.read_bytes())))
def base(**kw):
    return dict(dict(generation=7,append=True,reporting='words',language=None,context_id='ctx',
                     max_anchors=256,limits=list(DEFAULT),events=[]),**kw)
def clone(state):return [Buffer(b.bytes()) for b in state]

class AggregateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.d=Driver();path=os.environ.get('PIPECAT_TTS_AGGREGATE_ORACLE')
        cls.oracle=original.load(path) if path else None
        cls.native_traces=cls.native_operations=cls.fresh_calls=cls.emitted_events=cls.emitted_frames=0
    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(tts_aggregate_traces=cls.native_traces,operations=cls.native_operations,
            timed_events=cls.emitted_events,frames=cls.emitted_frames,fresh_original_transport_calls=cls.fresh_calls,
            native_calls=cls.d.calls)),flush=True)

    def test_01_all_actual_original_traces_and_clock_anchor_witnesses(self):
        control=fixture();inputs=cases();self.assertEqual(len(inputs),575)
        for (label,case),row in zip(inputs,control['observations'],strict=True):
            with self.subTest(label=label):
                wanted=row['result']
                if self.oracle:
                    self.assertEqual(original.observe(self.oracle,case),wanted);type(self).fresh_calls+=2
                rc,state=self.d.create(case);type(self).native_traces+=1
                if not wanted['ok']:
                    self.assertEqual(ERROR_NAMES.get(rc),wanted['error'],hex(rc))
                    self.assertEqual('mapper_new' if rc>=0x80001911 else 'alignment_new',wanted['phase'])
                    self.assertTrue(all(b.bytes()==bytes([FILL])*b.size for b in state[:3]));continue
                self.assertEqual(rc,0,hex(rc));self.assertEqual(self.d.snapshot(state),wanted['initial'])
                for index,(event,expected) in enumerate(zip(case['events'],wanted['steps'],strict=True)):
                    with self.subTest(operation=index,op=event['op']):
                        rc,observed,_=self.d.step(state,case,event);type(self).native_operations+=1
                        if expected['ok']:
                            self.assertEqual(rc,0,hex(rc));self.assertEqual(observed['events'],expected['events'])
                            self.assertEqual(observed['frames'],expected['frames'])
                            type(self).emitted_events+=len(observed['events']);type(self).emitted_frames+=len(observed['frames'])
                        else:
                            self.assertEqual(ERROR_NAMES.get(rc),expected['error'],hex(rc))
                            self.assertEqual('frames' if rc>=0x80001911 else 'alignment',expected['phase'])
                        self.assertEqual(self.d.snapshot(state),expected['state'])
                self.assertEqual(u64(state[3].bytes(),32)-1,wanted['execution']['allocated_frames'])
        print(json.dumps(dict(original=control['receipt']['execution'],fresh=bool(self.oracle))),flush=True)

    def test_02_all_capacity_failures_preserve_state_outputs_and_identity(self):
        case=base();rc,state=self.d.create(case);self.assertEqual(rc,0)
        self.assertEqual(self.d.step(state,case,register('hello world'))[0],0)
        saved=[b.bytes() for b in state]
        trial=clone(state);rc,_,out=self.d.step(trial,case,start());self.assertEqual(rc,0)
        sizes=[u64(out[0].bytes(),8),u64(out[1].bytes(),8),u64(out[1].bytes(),32)]
        for i in range(3):
            for capacity in sorted({0,1,sizes[i]-1}):
                trial=clone(state);caps=list(sizes);caps[i]=capacity
                self.assertEqual(self.d.step(trial,case,start(),capacities=caps)[0],L.ERRORS['SMALL'])
                self.assertEqual([b.bytes() for b in trial],saved)
        trial=clone(state);self.assertEqual(self.d.step(trial,case,start(),capacities=sizes)[0],0)
        rc,empty=self.d.create(case);self.assertEqual(rc,0)
        for i in range(3):
            trial=clone(empty);owned=u64(trial[i].bytes(),8);trial[i]=Buffer(trial[i].bytes()[:owned])
            before=[b.bytes() for b in trial];event=register('a') if i<2 else start()
            if i==2:
                self.assertEqual(self.d.step(trial,case,register('a'))[0],0);before=[b.bytes() for b in trial]
            self.assertEqual(self.d.step(trial,case,event)[0],L.ERRORS['SMALL'])
            self.assertEqual([b.bytes() for b in trial],before)
        exact=[u64(b.bytes(),8) for b in empty[:3]]
        for i in range(3):
            for n in (0,exact[i]-1):
                caps=list(exact);caps[i]=n;identity=self.d.identity();saved=identity.bytes()
                rc,trial=self.d.create(case,identity=identity,capacities=caps)
                self.assertEqual(rc,L.ERRORS['SMALL']);self.assertEqual(identity.bytes(),saved)
                self.assertTrue(all(b.bytes()==bytes([FILL])*b.size for b in trial[:3]))
        for n in (0,191):
            out=Buffer(n,fill=FILL);saved=[b.bytes() for b in state]
            self.assertEqual(self.d.invoke('pc_tts_alignment_aggregate_snapshot',state+[out]),L.ERRORS['SMALL'])
            self.assertEqual([b.bytes() for b in state],saved);self.assertEqual(out.bytes(),bytes([FILL])*n)

    def test_03_input_spans_poison_bool_utf8_and_state_validation_are_atomic(self):
        case=base();rc,state=self.d.create(case);self.assertEqual(rc,0)
        template=packet(case,register('a'));mutations=[]
        for at,value in [(0,0),(8,0),(16,0),(24,255),(32,2**64-1),(40,2**64-1),(96,2)]:
            raw=bytearray(template);set64(raw,at,value);mutations.append((bytes(raw),L.ERRORS['ARGUMENT']))
        raw=bytearray(template);raw[u64(raw,32)]=255;mutations.append((bytes(raw),L.ERRORS['UTF8']))
        mutations.extend((bytes(n),L.ERRORS['ARGUMENT']) for n in (0,1,255))
        for raw,expected in mutations:
            r=Buffer(raw);out=[Buffer(256,fill=FILL) for _ in range(3)];buffers=state+[r]+out
            before=[b.bytes() for b in buffers]
            self.assertEqual(self.d.invoke('pc_tts_alignment_aggregate_step',buffers),expected)
            self.assertEqual([b.bytes() for b in buffers],before)
        for owner,offset,value in [(0,0,0),(0,112,1),(0,232,2**64-1),(0,104,8),(1,8,2**64-1),(2,24,99),(3,0,0)]:
            bad=clone(state);raw=bytearray(bad[owner].bytes());set64(raw,offset,value);bad[owner]=Buffer(raw)
            out=Buffer(192,fill=FILL);before=[b.bytes() for b in bad]+[out.bytes()]
            result=self.d.invoke('pc_tts_alignment_aggregate_snapshot',bad+[out])
            self.assertIn(result,(L.ERRORS['STATE'],L.ERRORS['IDENTITY']))
            self.assertEqual([b.bytes() for b in bad]+[out.bytes()],before)
        selected=cases()[0][1];control=fixture()['observations'][0]['result']
        rc,poisoned=self.d.create(selected,prefix=b'\xff\xfe\x80',suffix=b'\xed\xa0\x80');self.assertEqual(rc,0)
        for event,wanted in zip(selected['events'],control['steps'],strict=True):
            rc,observed,_=self.d.step(poisoned,selected,event,prefix=b'\x80',suffix=b'\xff')
            if wanted['ok']:
                self.assertEqual(rc,0);self.assertEqual(observed,dict(events=wanted['events'],frames=wanted['frames']))
            else:self.assertEqual(ERROR_NAMES.get(rc),wanted['error'])
            self.assertEqual(self.d.snapshot(poisoned),wanted['state'])
        limits=list(DEFAULT);limits[3]=2**64-1
        case=base(limits=limits);rc,state=self.d.create(case);self.assertEqual(rc,0)
        self.assertEqual(self.d.step(state,case,register('a'))[0],0)
        self.assertEqual(self.d.step(state,case,skip('b'))[0],0)
        main=state[0].bytes();at=u64(main,L.STATE_FIELDS['RECORDS']);at+=u64(main,at)
        self.assertEqual(u64(main,at+L.SLOT_FIELDS['TYPE']),2)
        for first,second in [('DISPLAY','ORIGINAL'),('ORIGINAL','DISPLAY')]:
            raw=bytearray(main);total=u64(raw,at+L.SLOT_FIELDS[first])+u64(raw,at+L.SLOT_FIELDS[second])
            set64(raw,at+L.SLOT_FIELDS[first],2**64-1);set64(raw,at+L.SLOT_FIELDS[second],total+1)
            bad=[Buffer(raw)]+[Buffer(x.bytes()) for x in state[1:]];out=Buffer(192,fill=FILL)
            before=[x.bytes() for x in bad]+[out.bytes()]
            self.assertEqual(self.d.invoke('pc_tts_alignment_aggregate_snapshot',bad+[out]),L.ERRORS['STATE'])
            self.assertEqual([x.bytes() for x in bad]+[out.bytes()],before)

    def test_04_all_foreign_borrow_guards(self):
        case=base();rc,state=self.d.create(case);self.assertEqual(rc,0)
        r=Buffer(packet(case,start()));out=[Buffer(4096,fill=FILL) for _ in range(3)]
        surfaces=[('step',state+[r]+out,{0,1,2,3,5,6,7}),
            ('snapshot',state+[Buffer(192,fill=FILL)],{4}),('clear',state,{0,1,2}),
            ('new',[Buffer(packet(case)),self.d.identity()]+[Buffer(4096,fill=FILL) for _ in range(3)],{1,2,3,4})]
        for suffix,buffers,mutable in surfaces:
            name='pc_tts_alignment_aggregate_'+suffix;normal=args(buffers);before=[b.bytes() for b in buffers]
            for i in range(len(buffers)):
                for pointer,size,expected in [(normal[2*i],MAX+1,1),(None,1,2),(C.c_void_p(2**64-8),16,3)]:
                    altered=list(normal);altered[2*i:2*i+2]=[pointer,size]
                    self.assertEqual(getattr(self.d.lib,name)(*altered),expected<<32);self.d.calls+=1
            for i,j in itertools.combinations(range(len(buffers)),2):
                if not ({i,j}&mutable):continue
                altered=list(normal);altered[2*j:2*j+2]=[normal[2*i],1]
                self.assertEqual(getattr(self.d.lib,name)(*altered),4<<32);self.d.calls+=1
            self.assertEqual([b.bytes() for b in buffers],before)
            for b in buffers:b.assert_canaries()

    def test_05_exact_one_mib_owned_state_and_explicit_larger_representation_refusals(self):
        limits=list(DEFAULT);limits[2]=2**64-1
        case=base(context_id='context8',limits=limits)
        rc,state=self.d.create(case);self.assertEqual(rc,0)
        sequence=[register('a'*65536) for _ in range(5)]+[register('a'*20003)]
        for event in sequence:self.assertEqual(self.d.step(state,case,event)[0],0)
        self.assertEqual(sum(u64(b.bytes(),8) for b in state[:3])+80,MAX)
        before=[b.bytes() for b in state]
        for event in (register('a'),start(),word('a')):
            self.assertEqual(self.d.step(state,case,event)[0],L.ERRORS['PROFILE'])
            self.assertEqual([b.bytes() for b in state],before)
        rc,observed,_=self.d.step(state,case,finish());self.assertEqual(rc,0)
        self.assertTrue(self.d.snapshot(state)['closed'])
        self.assertEqual([u64(b.bytes(),8) for b in state[:3]],[520,32,136])
        if self.oracle:
            control=original.observe(self.oracle,dict(case,events=sequence+[finish()]))
            self.assertTrue(control['ok']);self.assertTrue(all(x['ok'] for x in control['steps']))
            self.assertEqual(observed,dict(events=control['steps'][-1]['events'],frames=control['steps'][-1]['frames']))
            type(self).fresh_calls+=2
        for index,event in [(6,word('a'*4097)),(8,register('a-'*4098+'z')),(3,register('a'*65537))]:
            limits=list(DEFAULT);limits[index]=2**64-1
            case=base(limits=limits);rc,state=self.d.create(case);self.assertEqual(rc,0)
            before=[b.bytes() for b in state]
            self.assertEqual(self.d.step(state,case,event)[0],L.ERRORS['PROFILE'])
            self.assertEqual([b.bytes() for b in state],before)

    def test_06_shared_native_identity_distinct_contexts_and_anchor_retirement(self):
        identity=self.d.identity();a=base(generation=7);b=base(generation=8)
        rc,first=self.d.create(a,identity=identity);self.assertEqual(rc,0)
        rc,second=self.d.create(b,identity=identity);self.assertEqual(rc,0)
        self.assertEqual([u64(state[0].bytes(),32) for state in (first,second)],[0,1])
        self.assertEqual(self.d.step(first,a,register('a'))[0],0)
        self.assertEqual(self.d.step(second,b,register('b'))[0],0)
        starts=[]
        for state,case in [(first,a),(second,b)]:
            rc,observed,_=self.d.step(state,case,start());self.assertEqual(rc,0);starts.append(observed['frames'])
        self.assertEqual([[x['id'] for x in frames] for frames in starts],[[1],[2]])
        for state,case,text,anchor,ids in [(first,a,'a',1,[3,4]),(second,b,'b',2,[5,6])]:
            rc,observed,_=self.d.step(state,case,word(text));self.assertEqual(rc,0)
            self.assertEqual([x['id'] for x in observed['frames']],ids)
            self.assertEqual(observed['frames'][-1]['payload']['segment_id'],anchor)
            self.assertEqual(u64(state[2].bytes(),88),0)
        wrong=[first[0],first[1],second[2],identity];out=Buffer(192,fill=FILL)
        before=[x.bytes() for x in wrong]+[out.bytes()]
        self.assertEqual(self.d.invoke('pc_tts_alignment_aggregate_snapshot',wrong+[out]),L.ERRORS['STATE'])
        self.assertEqual([x.bytes() for x in wrong]+[out.bytes()],before)
        before=[x.bytes() for x in first];other=[x.bytes() for x in second[:3]]
        self.assertEqual(self.d.invoke('pc_tts_alignment_aggregate_clear',first),0)
        for current,prior in zip(first[:3],before[:3],strict=True):
            used=u64(prior,8);self.assertEqual(current.bytes(),bytes(used)+prior[used:])
        self.assertEqual(identity.bytes(),before[3]);self.assertEqual([x.bytes() for x in second[:3]],other)
        self.assertEqual(self.d.step(second,b,finish())[0],0)

    def test_07_unaligned_views_and_exactly_adjacent_borrows(self):
        from tts_alignment_aggregate_wire import events as decode_events,snapshot as decode_snapshot
        from tts_alignment_frames_wire import decode_frames
        class Unaligned(Buffer):
            def __init__(self,data_or_size,offset,fill=FILL):
                data=bytes([fill])*data_or_size if isinstance(data_or_size,int) else bytes(data_or_size)
                self.size=len(data);self.prefix=bytes(range(32))+b'\xdd'*offset;self.suffix=bytes(reversed(range(32)))
                self._buffer=C.create_string_buffer(self.prefix+data+self.suffix)
                self.ptr=self.pointer=C.c_void_p(C.addressof(self._buffer)+len(self.prefix))
        case=cases()[0][1];wanted=fixture()['observations'][0]['result']
        for offset in range(1,8):
            identity=Unaligned(80,offset)
            self.assertEqual(self.d.invoke('pc_tts_frame_identity_init',[identity]),0)
            state=[Unaligned(8192,offset) for _ in range(3)]+[identity]
            request=Unaligned(packet(case),offset);request_before=request.bytes()
            self.assertEqual(self.d.invoke('pc_tts_alignment_aggregate_new',[request,identity]+state[:3]),0)
            self.assertEqual(request.bytes(),request_before)
            for event,expected in zip(case['events'],wanted['steps'],strict=True):
                request=Unaligned(packet(case,event),offset);outputs=[Unaligned(8192,offset) for _ in range(3)]
                request_before=request.bytes();rc=self.d.invoke('pc_tts_alignment_aggregate_step',state+[request]+outputs)
                self.assertEqual(request.bytes(),request_before)
                if expected['ok']:
                    self.assertEqual(rc,0);er,fr,pool=[b.bytes() for b in outputs]
                    self.assertEqual(decode_events(er[:u64(er,8)],pool[:u64(fr,32)],u64(state[0].bytes(),32)),expected['events'])
                    self.assertEqual(decode_frames(fr[:u64(fr,8)],pool[:u64(fr,32)]),expected['frames'])
                    for buffer,used in zip(outputs,[u64(er,8),u64(fr,8),u64(fr,32)],strict=True):
                        self.assertEqual(buffer.bytes()[used:],bytes([FILL])*(buffer.size-used))
                else:
                    self.assertEqual(ERROR_NAMES.get(rc),expected['error'])
                    self.assertTrue(all(b.bytes()==bytes([FILL])*b.size for b in outputs))
                output=Unaligned(211,offset);before=[b.bytes() for b in state]
                self.assertEqual(self.d.invoke('pc_tts_alignment_aggregate_snapshot',state+[output]),192)
                self.assertEqual(decode_snapshot(output.bytes()),expected['state'])
                self.assertEqual([b.bytes() for b in state],before)
                self.assertEqual(output.bytes()[192:],bytes([FILL])*19)
            self.assertEqual(self.d.invoke('pc_tts_alignment_aggregate_clear',state),0)
        raw=packet(base());sizes=[80,8192,8192,8192,len(raw)];owner=Buffer(sum(sizes),fill=FILL)
        class View:
            def __init__(self,offset,size):self.ptr=C.c_void_p(owner.ptr.value+offset);self.size=size
            def bytes(self):return C.string_at(self.ptr,self.size)
            def assert_canaries(self):owner.assert_canaries()
        views=[];offset=0
        for size in sizes:views.append(View(offset,size));offset+=size
        C.memmove(views[-1].ptr,raw,len(raw))
        self.assertEqual(self.d.invoke('pc_tts_frame_identity_init',[views[0]]),0)
        self.assertEqual(self.d.invoke('pc_tts_alignment_aggregate_new',[views[-1]]+views[:-1]),0)
        self.assertEqual(views[-1].bytes(),raw)
        self.assertEqual(self.d.snapshot(views[1:4]+views[:1])['context'],dict(generation=7,serial=0))

    def test_08_every_real_allocation_failure_is_atomic_and_all_owners_are_zeroed(self):
        from tts_alignment_aggregate_ownership import ALLOCATOR_C
        with tempfile.TemporaryDirectory(prefix='pipecat-tts-aggregate-faults-') as directory:
            root=Path(directory);source=root/'observer.c';library=root/'observer.so';source.write_text(ALLOCATOR_C)
            subprocess.run(['cc','-shared','-fPIC','-O2','-fno-builtin','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],
                           check=True,capture_output=True,text=True,timeout=30)
            env=dict(os.environ,LD_PRELOAD=str(library))
            run=subprocess.run([sys.executable,'-B',str(HERE/'tts_alignment_aggregate_ownership.py')],cwd=HERE,
                env=env,check=True,capture_output=True,text=True,timeout=180)
            report=json.loads(run.stdout);self.assertEqual(report['status'],'PASS')
            self.assertTrue(report['positive_control']);self.assertGreater(report['faults'],100)
            self.assertEqual(report['dirty_frees'],0);self.assertEqual(report['live_owners'],0)
            type(self).allocation_report=report;print(json.dumps(dict(allocation_probe=report)),flush=True)

    def test_09_retained_evidence_mutations_and_native_execution_identity(self):
        retained=fixture()
        def changed_case(value):value['cases_sha256']='0'*64
        def missing_observation(value):value['observations'].pop()
        def changed_input(value):value['observations'][0]['input_sha256']='0'*64
        def changed_observation(value):value['observations'][0]['result']['initial']['last_pts']^=1
        def changed_execution(value):value['receipt']['execution']['cases']+=1
        def changed_source(value):value['receipt']['source_snapshot']=[]
        for mutate in (changed_case,missing_observation,changed_input,changed_observation,changed_execution,changed_source):
            value=copy.deepcopy(retained);mutate(value)
            with self.assertRaises((ValueError,KeyError,TypeError),msg=mutate.__name__):original.validate_fixture(value)
        receipt=self.d.lib.hia_receipt;shared=receipt['artifacts']['shared'];claims=shared['claims']
        self.assertTrue(claims['direct_machine_code']);self.assertTrue(claims['standalone_core_reverified'])
        for field in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used','rust_reference_required'):
            self.assertFalse(claims[field],field)
        self.assertEqual(shared['artifact_sha256'],hashlib.sha256(self.d.lib.hia_artifact.read_bytes()).hexdigest())
        self.assertEqual(receipt['source_sha256'],hashlib.sha256((HIA_ROOT/'text/tts_alignment_aggregate.hia').read_bytes()).hexdigest())
        self.assertEqual(receipt['abi_sha256'],hashlib.sha256((HIA_ROOT/'text/tts_alignment_aggregate.abi.json').read_bytes()).hexdigest())
        symbols=subprocess.run(['nm','-D','--undefined-only',str(self.d.lib.hia_artifact)],check=True,
                               capture_output=True,text=True,timeout=10).stdout.splitlines()
        imports={line.split()[-1].split('@')[0] for line in symbols if line.split()}
        self.assertEqual(imports,{'abort','calloc','free','memcpy','memmove','memset'})
        self.assertEqual(imports,set(shared['binary_inventory']['unresolved_imports']))

if __name__=='__main__':unittest.main()
