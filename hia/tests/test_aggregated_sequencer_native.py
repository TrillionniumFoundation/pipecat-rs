"""Actual multi-context sequencer differential, failure and lifetime controls."""
from __future__ import annotations
import copy,ctypes as C,gzip,hashlib,json,os,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT
import aggregated_sequencer_build_oracle as original
import aggregated_sequencer_cases as corpus
from aggregated_sequencer_wire import Driver,L,MAX,FILL,ERROR_NAMES,arguments,packet,put,u64

HERE=Path(__file__).resolve().parent
U64=2**64-1
def fixture():return original.validate_fixture(json.loads(gzip.decompress((HERE/'data/aggregated_sequencer_original.json.gz').read_bytes())))
def address(b,n=0):return C.c_void_p(b.ptr.value+n)
def change(b,at,value):C.memmove(address(b,at),struct.pack('<Q',value),8)
def clones(state):return [Buffer(b.bytes()) for b in state]

class SequencerTests(unittest.TestCase):
    def test_01_all_original_multi_context_lifecycles(self):
        data=fixture();fresh_path=os.environ.get('PIPECAT_AGGREGATED_SEQUENCER_ORACLE')
        live=original.load(fresh_path) if fresh_path else None
        observations=[];calls=0;constructors=0;operations=0;semantic_errors=0;snapshots=0;emitted=0;d=Driver()
        for (label,case),row in zip(corpus.cases(),data['observations'],strict=True):
            expected=row['result']
            if live:self.assertEqual(original.observe(live,corpus.wire(case)),expected,label)
            d.owners.clear();d.handles.clear();identity=d.identity();states=[];created=[];contexts=[];segments=[]
            for index,spec in enumerate(case['instances']):
                rc,state=d.create(spec,identity,index);constructors+=1
                created.append(dict(ok=True) if not rc else dict(ok=False,error=ERROR_NAMES.get(rc,hex(rc))))
                states.append(None if rc else state)
            self.assertEqual(created,expected['constructors'],(label,'constructors'))
            def all_states():
                nonlocal snapshots
                result=[]
                for state in states:
                    if state is None:result.append(None)
                    else:result.append(d.snapshot(state,identity));snapshots+=1
                return result
            initial=all_states();self.assertEqual(initial,expected['initial'],(label,'initial'))
            steps=[]
            for offset,(event,control) in enumerate(zip(case['operations'],expected['operations'],strict=True)):
                target=states[event['owner']];self.assertIsNotNone(target,label)
                before_identity=identity.bytes()
                if event['op']=='snapshot':d.snapshot(target,identity);result=dict(ok=True)
                else:rc,result,_=d.step(target,identity,event)
                self.assertEqual(identity.bytes(),before_identity,(label,offset,'read-only shared identity'))
                self.assertEqual(result,control['result'],(label,offset,event))
                if result['ok']:
                    if event['op']=='open':contexts.append(dict(handle=event['handle'],**result['id']))
                    if event['op'] in ('spoken','skipped'):segments.append(result['id'])
                    emitted+=len(result.get('events',[]))
                else:semantic_errors+=1
                actual=dict(owner=event['owner'],op=event['op'],result=result,state=all_states())
                self.assertEqual(actual,control,(label,offset,'state'));steps.append(actual);operations+=1
            final=all_states();self.assertEqual(final,expected['final'],(label,'final'))
            identities=dict(contexts=contexts,segments=segments,
                unique_contexts=len({(v['owner'],v['generation'],v['serial']) for v in contexts}),
                unique_segments=len({(v['owner'],v['generation'],v['serial']) for v in segments}))
            self.assertEqual(identities,expected['identities'],(label,'issued opaque IDs'))
            self.assertEqual(u64(identity.bytes(),24),sum(x['ok'] for x in created),label)
            self.assertEqual([u64(identity.bytes(),at) for at in (32,40,48,56,64)],[1,0,0,0,0],label)
            actual=dict(constructors=created,initial=initial,operations=steps,final=final,identities=identities)
            observations.append([label,actual]);calls=d.calls
        self.assertEqual((len(observations),constructors,operations,semantic_errors,emitted),(454,757,11103,3280,2960))
        print(json.dumps(dict(aggregated_sequencer_original='PASS',traces=len(observations),constructors=constructors,
            operations=operations,semantic_errors=semantic_errors,emitted_events=emitted,native_calls=calls,
            snapshots=snapshots,fresh_original=bool(live),original_observations_sha256=data['receipt']['execution']['observations_sha256'],
            native_observations_sha256=hashlib.sha256(json.dumps(observations,sort_keys=True,separators=(',',':')).encode()).hexdigest())),flush=True)

    def prepared(self,text='a b'):
        d=Driver();identity=d.identity();rc,state=d.create(corpus.spec(),identity)
        self.assertEqual(rc,0);self.assertEqual(d.step(state,identity,corpus.opened())[0],0)
        if text is not None:self.assertEqual(d.step(state,identity,corpus.spoken(text))[0],0)
        return d,identity,state

    def test_02_output_and_persistent_capacity_failures_are_atomic(self):
        d,identity,state=self.prepared();event=corpus.word('a');baseline=[b.bytes() for b in state]
        probe=clones(state);rc,result,out=d.step(probe,identity,event);self.assertEqual(rc,0)
        needed=[u64(out[0].bytes(),8),u64(out[0].bytes(),32),L.RESULT_BYTES]
        self.assertGreater(needed[1],0)
        for which in range(3):
            for size in sorted({0,1,needed[which]-1,needed[which]}):
                caps=list(needed);caps[which]=size;trial=[Buffer(x) for x in baseline]
                rc,actual,_=d.step(trial,identity,event,capacities=caps)
                self.assertEqual(rc,0 if size==needed[which] else L.ERRORS['SMALL'],(which,size))
                if rc:self.assertEqual([b.bytes() for b in trial],baseline)
                else:self.assertEqual(actual,result)
        for which in range(2):
            trial=[Buffer(x) for x in baseline];n=u64(baseline[which],8)
            trial[which]=Buffer(baseline[which][:n]);before=[b.bytes() for b in trial]
            rc,_,_=d.step(trial,identity,corpus.spoken('c'))
            self.assertEqual(rc,L.ERRORS['SMALL'],which);self.assertEqual([b.bytes() for b in trial],before)
        request=Buffer(packet(corpus.spec()));lib=d.lib
        for sizes in ((255,32),(256,31),(0,0),(256,32)):
            i=d.identity();s,b=(Buffer(n,fill=FILL) for n in sizes);before=i.bytes()
            rc=lib.pc_aggregated_sequencer_new(*arguments(request,i,s,b))
            self.assertEqual(rc,0 if sizes==(256,32) else L.ERRORS['SMALL'],sizes)
            if rc:
                self.assertEqual(i.bytes(),before)
                self.assertEqual(s.bytes(),bytes([FILL])*s.size);self.assertEqual(b.bytes(),bytes([FILL])*b.size)
            for value in (request,i,s,b):value.assert_canaries()

    def test_03_typed_packet_state_and_identity_admission(self):
        d,identity,state=self.prepared();good=packet(None,corpus.word('a'),d.handles['a'])
        def raw(source,expected,states=None,ident=None):
            states=clones(state) if states is None else states;ident=Buffer(identity.bytes()) if ident is None else ident
            request=Buffer(source);outputs=[Buffer(1024,fill=FILL),Buffer(1024,fill=FILL),Buffer(64,fill=FILL)]
            values=states+[ident,request]+outputs;before=[b.bytes() for b in values]
            rc=d.lib.pc_aggregated_sequencer_step(*arguments(*values));self.assertEqual(rc,expected)
            if rc:self.assertEqual([b.bytes() for b in values],before)
            else:self.assertEqual(request.bytes(),source)
            for b in values:b.assert_canaries()
        for n in (0,1,7,8,24,80,159):raw(good[:n],L.ERRORS['ARGUMENT'])
        for at,value in ((0,0),(8,len(good)-1),(16,2),(24,0),(24,7),(64,2),(72,1),
                         (80,U64),(88,U64),(80,159),(96,1),(128,1),(152,1)):
            bad=bytearray(good);put(bad,at,value);raw(bad,L.ERRORS['ARGUMENT'])
        bad=bytearray(good);bad[160]=255;raw(bad,L.ERRORS['UTF8'])
        raw(packet(None,corpus.word('a'),d.handles['a'],prefix=b'\xff',suffix=b'\xfe'),0)
        for which,at,value in ((0,0,0),(0,8,U64),(0,16,2),(0,56,U64),(0,64,U64),
                              (0,80,257),(0,88,1),(0,168,1),(0,256,1000),
                              (1,0,0),(1,8,U64),(1,16,U64)):
            trial=clones(state);change(trial[which],at,value);raw(good,L.ERRORS['STATE'],trial)
        i=Buffer(identity.bytes());change(i,24,0);raw(good,L.ERRORS['IDENTITY'],ident=i)
        i=Buffer(identity.bytes());change(i,0,0);raw(good,L.ERRORS['IDENTITY'],ident=i)
        for capacity in (0,1,127,128):
            output=Buffer(capacity,fill=FILL);before=[b.bytes() for b in state]+[identity.bytes()]
            rc=d.lib.pc_aggregated_sequencer_snapshot(*arguments(*state,identity,output))
            self.assertEqual(rc,0 if capacity==128 else L.ERRORS['SMALL'])
            self.assertEqual([b.bytes() for b in state]+[identity.bytes()],before)
            if rc:self.assertEqual(output.bytes(),bytes([FILL])*capacity)
            output.assert_canaries()
        # Concatenated UTF-8 validity is insufficient: each stored text value
        # must be independently valid even when a forged split preserves bytes.
        self.assertEqual(d.step(state,identity,corpus.skipped('é',raw=''))[0],0)
        start=u64(state[0].bytes(),80)+L.SLOT_HEADER
        trial=clones(state);change(trial[0],start+64,1);change(trial[0],start+72,1)
        raw(good,L.ERRORS['STATE'],trial)

    def test_04_foreign_extent_pointer_wrap_alias_and_unaligned(self):
        d,identity,state=self.prepared();request=Buffer(packet(None,corpus.word('a'),d.handles['a']))
        event,pool,result=Buffer(1024,fill=FILL),Buffer(1024,fill=FILL),Buffer(64,fill=FILL)
        constructors=[Buffer(packet(corpus.spec())),Buffer(identity.bytes()),Buffer(256,fill=FILL),Buffer(32,fill=FILL)]
        exports=[('pc_aggregated_sequencer_new',constructors,[1,2,3]),
                 ('pc_aggregated_sequencer_step',state+[identity,request,event,pool,result],[0,1,4,5,6]),
                 ('pc_aggregated_sequencer_snapshot',state+[identity,Buffer(128,fill=FILL)],[3]),
                 ('pc_aggregated_sequencer_clear',state,[0,1])]
        for name,values,mutable in exports:
            before=[b.bytes() for b in values];base=arguments(*values);fn=getattr(d.lib,name)
            for index in range(len(values)):
                for pointer,size,code in ((values[index].ptr,MAX+1,1<<32),(None,1,2<<32),(C.c_void_p(U64-7),16,3<<32)):
                    args=list(base);args[index*2:index*2+2]=[pointer,size]
                    self.assertEqual(fn(*args),code,(name,index,code))
                    self.assertEqual([b.bytes() for b in values],before)
            for left in mutable:
                for right in range(len(values)):
                    if left==right:continue
                    args=list(base);args[right*2:right*2+2]=[values[left].ptr,values[left].size]
                    self.assertEqual(fn(*args),4<<32,(name,left,right))
                    self.assertEqual([b.bytes() for b in values],before)
            for b in values:b.assert_canaries()
        # Shift all seven byte views, including opaque state, together by every
        # nonzero alignment. No pointer-to-struct interpretation is permissible.
        reference=clones(state);rc,_,expected_outputs=d.step(reference,identity,corpus.word('a'),capacities=[1024,1024,64]);self.assertEqual(rc,0)
        originals=[b.bytes() for b in state]+[identity.bytes(),request.bytes(),bytes([FILL])*1024,bytes([FILL])*1024,bytes([FILL])*64]
        for shift in range(1,8):
            storage=[Buffer(b'\xdd'*shift+raw+b'\xee'*9) for raw in originals]
            args=[x for b,raw in zip(storage,originals,strict=True) for x in (address(b,shift),len(raw))]
            self.assertEqual(d.lib.pc_aggregated_sequencer_step(*args),0,shift)
            actual=[b.bytes()[shift:shift+len(raw)] for b,raw in zip(storage,originals,strict=True)]
            self.assertEqual(actual[:2],[b.bytes() for b in reference]);self.assertEqual(actual[2:4],originals[2:4])
            self.assertEqual(actual[4:],[b.bytes() for b in expected_outputs])
            for b in storage:
                self.assertEqual(b.bytes()[:shift],b'\xdd'*shift);self.assertEqual(b.bytes()[-9:],b'\xee'*9);b.assert_canaries()

    def test_05_retained_outputs_inputs_sources_and_actual_calls_are_bound(self):
        data=fixture();mutations=[]
        bad=copy.deepcopy(data);bad['observations'][0]['input_sha256']='0'*64;mutations.append(bad)
        bad=copy.deepcopy(data);bad['observations'].pop();mutations.append(bad)
        bad=copy.deepcopy(data);bad['observations'][0]['result']['operations'][0]['result']['id']['serial']+=1;mutations.append(bad)
        bad=copy.deepcopy(data);bad['observations'][0]['result']['execution']['contexts_issued']+=1;mutations.append(bad)
        bad=copy.deepcopy(data);bad['receipt']['execution']['observations_sha256']='0'*64;mutations.append(bad)
        bad=copy.deepcopy(data);bad['receipt']['source_snapshot'][0]['sha256']='0'*64;mutations.append(bad)
        for index,bad in enumerate(mutations):
            with self.assertRaises((ValueError,AssertionError),msg=str(index)):original.validate_fixture(bad)

    def test_06_checked_identity_boundaries_and_retired_bytes(self):
        d,identity,state=self.prepared();old_identity=identity.bytes()
        # These canonical synthetic states reach checked-add boundaries without
        # claiming to execute 2**64 operations in the original implementation.
        for at,event in ((40,corpus.opened('next')),(48,corpus.spoken('next'))):
            trial=clones(state);change(trial[0],at,U64);before=[b.bytes() for b in trial]
            self.assertEqual(d.snapshot(trial,identity)['pending_slots'],1)
            self.assertEqual(d.step(trial,identity,event)[0],L.ERRORS['IDENTITY_EXHAUSTED'])
            self.assertEqual([b.bytes() for b in trial],before)
        trial=clones(state);change(trial[0],40,U64);change(trial[0],96,1)
        self.assertEqual(d.step(trial,identity,corpus.opened('next'))[0],L.ERRORS['CONTEXTS'])
        before=[b.bytes() for b in state];old_next=[u64(before[0],at) for at in (40,48)]
        rc,result,_=d.step(state,identity,corpus.op('interrupt'));self.assertEqual(rc,0);self.assertEqual(result['value'],51)
        self.assertEqual([u64(state[0].bytes(),at) for at in (40,48)],old_next)
        for b,raw in zip(state,before,strict=True):
            new,old=u64(b.bytes(),8),u64(raw,8)
            self.assertEqual(b.bytes()[new:old],bytes(old-new));self.assertEqual(b.bytes()[old:],raw[old:])
        self.assertEqual(d.step(state,identity,corpus.word('a'))[0],L.ERRORS['STALE_GENERATION'])
        before=[b.bytes() for b in state]
        self.assertEqual(d.lib.pc_aggregated_sequencer_clear(*arguments(*state)),0)
        for b,raw in zip(state,before,strict=True):
            used=u64(raw,8);self.assertEqual(b.bytes()[:used],bytes(used));self.assertEqual(b.bytes()[used:],raw[used:])
        self.assertEqual(identity.bytes(),old_identity)

    def test_07_all_actual_allocator_faults_rollback_and_erase(self):
        from aggregated_sequencer_ownership import ALLOCATOR_C
        with tempfile.TemporaryDirectory(prefix='pipecat-sequencer-owner-') as directory:
            directory=Path(directory);source=directory/'observer.c';library=directory/'observer.so';source.write_text(ALLOCATOR_C)
            subprocess.run([os.environ.get('CC','cc'),'-shared','-fPIC','-O2','-fno-builtin','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],capture_output=True,text=True,check=True)
            p=subprocess.run([sys.executable,'-B',str(HERE/'aggregated_sequencer_ownership.py')],env=dict(os.environ,LD_PRELOAD=str(library)),capture_output=True,text=True,timeout=180)
            self.assertEqual(p.returncode,0,p.stdout+p.stderr);evidence=json.loads(p.stdout)
            self.assertEqual(evidence['status'],'PASS');self.assertTrue(evidence['positive_control'])
            self.assertGreaterEqual(evidence['paths'],20);self.assertGreaterEqual(evidence['faults'],150)
            self.assertGreaterEqual(evidence['noallocation_calls'],4)
            self.assertEqual((evidence['dirty_frees'],evidence['live_owners']),(0,0))
            print(json.dumps(dict(aggregated_sequencer_ownership=evidence),sort_keys=True),flush=True)

    def test_08_exact_persistent_byte_profile_and_uncapped_configured_counts(self):
        d,identity,state=self.prepared('a');total=lambda:u64(state[0].bytes(),8)+u64(state[1].bytes(),8)+80
        sizes=[]
        while total()+L.SLOT_HEADER+65536<=MAX:
            self.assertEqual(d.step(state,identity,corpus.skipped('x'*65536,raw=''))[0],0);sizes.append(65536)
        remainder=MAX-total()-L.SLOT_HEADER;self.assertGreaterEqual(remainder,0)
        self.assertEqual(d.step(state,identity,corpus.skipped('x'*remainder,raw=''))[0],0);sizes.append(remainder)
        self.assertEqual(total(),MAX);self.assertEqual(d.snapshot(state,identity)['pending_slots'],len(sizes)+1)
        initial=[b.bytes() for b in state]
        for event in (corpus.opened('extra'),corpus.skipped('',raw=''),corpus.spoken('x')):
            rc,_,_=d.step(state,identity,event);self.assertEqual(rc,L.ERRORS['PROFILE'])
            self.assertEqual([b.bytes() for b in state],initial)
        rc,result,_=d.step(state,identity,corpus.word('a'));self.assertEqual(rc,0)
        self.assertEqual([len(e['text']) for e in result['events'] if e['kind']=='skipped'],sizes)
        self.assertEqual(d.snapshot(state,identity)['pending_slots'],0)
        for b,raw in zip(state,initial,strict=True):
            new,old=u64(b.bytes(),8),u64(raw,8);self.assertEqual(b.bytes()[new:old],bytes(old-new))
            self.assertEqual(b.bytes()[old:],raw[old:])
        # The defaults remain 32/256. Larger original configurations retain
        # their values and admit counts above both defaults when bytes fit.
        limits=list(corpus.DEFAULT);limits[0]=64;limits[1]=512
        d=Driver();identity=d.identity();rc,state=d.create(corpus.spec(limits=limits),identity);self.assertEqual(rc,0)
        for index in range(33):self.assertEqual(d.step(state,identity,corpus.opened('a' if index==0 else str(index)))[0],0)
        self.assertEqual(d.step(state,identity,corpus.spoken('a'))[0],0)
        for _ in range(257):self.assertEqual(d.step(state,identity,corpus.skipped('x',raw=''))[0],0)
        snapshot=d.snapshot(state,identity);self.assertEqual((snapshot['live_contexts'],snapshot['pending_slots']),(33,258))
        self.assertEqual([u64(state[0].bytes(),at) for at in (96,104)],[64,512])
        # Refusals caused only by the frozen tracker/word physical profile
        # remain infrastructure errors, with no original semantic cancellation.
        limits=list(corpus.DEFAULT);limits[3]=65537;limits[6]=4097
        d=Driver();identity=d.identity();rc,state=d.create(corpus.spec(limits=limits),identity);self.assertEqual(rc,0)
        self.assertEqual(d.step(state,identity,corpus.opened())[0],0);before=[b.bytes() for b in state]
        for event in (corpus.spoken('a'*65537),corpus.word('a'*4097)):
            self.assertEqual(d.step(state,identity,event)[0],L.ERRORS['PROFILE']);self.assertEqual([b.bytes() for b in state],before)
        print(json.dumps(dict(aggregated_sequencer_byte_profile='PASS',exact_bytes=MAX,retired_skipped_slots=len(sizes),
            larger_configuration_contexts=33,larger_configuration_pending_slots=258,default_contexts=32,default_slots=256)),flush=True)

    def test_09_direct_machine_code_and_deterministic_author(self):
        d=Driver();receipt=d.lib.hia_receipt;self.assertEqual(receipt['status'],'NATIVE_EMITTED')
        claims=receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
        for key in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used'):self.assertFalse(claims[key])
        hepta=os.environ.get('PIPECAT_HEPTA_ROOT')
        if not hepta:raise RuntimeError('PIPECAT_HEPTA_ROOT required for deterministic author check')
        p=subprocess.run([sys.executable,'-B',str(HIA_ROOT/'text/generate_aggregated_sequencer.py'),'--hepta',hepta,'--check'],capture_output=True,text=True,timeout=120)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr);budget=json.loads(p.stdout)
        self.assertEqual(budget['status'],'AUTHORING_ONLY');self.assertEqual(budget['functions'],39)
        self.assertLessEqual(budget['lines'],16384);self.assertLessEqual(budget['bytes'],MAX)
        symbols=subprocess.run(['nm','-D','--undefined-only',str(d.lib.hia_artifact)],capture_output=True,text=True,check=True).stdout
        names={line.split()[-1].split('@')[0] for line in symbols.splitlines() if line.split()}
        self.assertLessEqual(names,{'abort','calloc','malloc','free','memcpy','memmove','memset'})

if __name__=='__main__':unittest.main()
