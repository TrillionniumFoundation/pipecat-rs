"""Original full-crate timestamp evidence, native atomic spans, and zero allocation."""
from __future__ import annotations
import copy,ctypes as C,gzip,hashlib,itertools,json,os,random,shutil,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT,load_module
import word_timestamps_build_oracle as original
from word_timestamps_cases import BITS,cases

HERE=Path(__file__).resolve().parent
MAX=1048576
ARGUMENT,UTF8,PROFILE,SMALL=range(0x80001301,0x80001305)
FIXTURE=HERE/'data/word_timestamps_original.json.gz'
FILL=0xa7

def fixture():return original.validate_fixture(json.loads(gzip.decompress(FIXTURE.read_bytes())))
def arguments(buffers):return list(itertools.chain.from_iterable((b.ptr,b.size) for b in buffers))
def offset(buffer,n):return C.c_void_p(buffer.ptr.value+n)

def pack(case,prefix=b'',suffix=b''):
    rows=bytearray();pool=bytearray(prefix);known={}
    for token in case['tokens']:
        raw=token['text'].encode()
        if raw not in known:known[raw]=len(pool);pool.extend(raw)
        rows.extend(struct.pack('<IIQ',known[raw],len(raw),token['timestamp_bits']))
    pool.extend(suffix)
    return bytes(rows),bytes(pool)

def expected_bytes(words):
    rows=bytearray();pool=bytearray()
    for token in words:
        raw=token['text'].encode();rows.extend(struct.pack('<IIQ',len(pool),len(raw),token['timestamp_bits']));pool.extend(raw)
    return bytes(rows),bytes(pool),struct.pack('<IIII',1,len(words),len(rows),len(pool))

def unpack(rows,pool,meta):
    version,count,nodebytes,poolbytes=struct.unpack('<IIII',meta)
    assert version==1 and nodebytes==count*16
    assert nodebytes==len(rows) and poolbytes==len(pool)
    words=[];at=0
    for i in range(count):
        begin,length,bits=struct.unpack_from('<IIQ',rows,i*16)
        assert begin==at and begin+length<=len(pool)
        words.append(dict(text=pool[begin:begin+length].decode(),timestamp_bits=bits));at+=length
    assert at==len(pool)
    return words

class WordTimestampsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module('text/word_timestamps');cls.calls=cls.original_calls=cls.retained=0
        path=os.environ.get('PIPECAT_WORD_TIMESTAMPS_ORACLE')
        cls.oracle=original.load(path) if path else None
    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(word_timestamps_retained=cls.retained,
            fresh_original_merge_calls=cls.original_calls,native_calls=cls.calls)),flush=True)
    def invoke(self,name,buffers):
        type(self).calls+=1
        return getattr(self.lib,'pc_word_timestamps_'+name)(*arguments(buffers))
    def stable(self,buffers,before):
        self.assertEqual([b.bytes() for b in buffers],before)
        for b in buffers:b.assert_canaries()
    def execute(self,rows,pool,expected=0):
        r,p,m=Buffer(rows),Buffer(pool),Buffer(29,fill=FILL);before=[r.bytes(),p.bytes()]
        status=self.invoke('size',[r,p,m]);self.assertEqual(status,expected)
        self.stable([r,p],before)
        if status:
            self.assertEqual(m.bytes(),bytes([FILL])*29)
            o,q,n=Buffer(64,fill=FILL),Buffer(64,fill=FILL),Buffer(29,fill=FILL)
            unchanged=[b.bytes() for b in [r,p,o,q,n]]
            self.assertEqual(self.invoke('write',[r,p,o,q,n]),expected)
            self.stable([r,p,o,q,n],unchanged)
            return None
        metadata=m.bytes()[:16];version,count,nr,np=struct.unpack('<IIII',metadata)
        self.assertEqual((version,nr),(1,count*16));self.assertEqual(m.bytes()[16:],bytes([FILL])*13)
        o,q,n=Buffer(min(MAX,nr+19),fill=FILL),Buffer(min(MAX,np+23),fill=FILL),Buffer(31,fill=FILL)
        self.assertEqual(self.invoke('write',[r,p,o,q,n]),0)
        self.stable([r,p],before)
        self.assertEqual(n.bytes(),metadata+bytes([FILL])*15)
        self.assertEqual(o.bytes()[nr:],bytes([FILL])*(o.size-nr))
        self.assertEqual(q.bytes()[np:],bytes([FILL])*(q.size-np))
        for b in (m,o,q,n):b.assert_canaries()
        return unpack(o.bytes()[:nr],q.bytes()[:np],metadata)

    def test_01_all_retained_original_words_and_exact_timestamp_bits(self):
        control=fixture();inputs=cases();self.assertEqual(len(inputs),4628)
        for (label,case),row in zip(inputs,control['observations'],strict=True):
            with self.subTest(label=label):
                rows,pool=pack(case)
                wanted=(1<<32) if max(len(rows),len(pool))>MAX else (
                    PROFILE if sum(len(t['text'].encode()) for t in case['tokens'])>MAX else 0)
                result=self.execute(rows,pool,wanted)
                if not wanted:self.assertEqual(result,row['result']['words'])
                else:self.assertTrue(label.startswith('outside-profile-'))
                if self.oracle:
                    self.assertEqual(original.observe(self.oracle,case),row['result']);type(self).original_calls+=2
                type(self).retained+=1
        print(json.dumps(dict(word_timestamps_original=control['receipt']['execution'],fresh=bool(self.oracle))),flush=True)

    def test_02_repeated_partial_overlapping_spans_poison_and_unaligned_buffers(self):
        texts=[' é','!?',' a','é','!?',' '];raw=b'\xff'+(' é!? a').encode()+b'\xfe'
        positions=[(1,3),(4,2),(6,2),(2,2),(4,2),(1,1)]
        bits=list(BITS[:6]);rows=b''.join(struct.pack('<IIQ',b,n,t) for (b,n),t in zip(positions,bits))
        expected=[dict(text='é!?',timestamp_bits=bits[0]),dict(text='a',timestamp_bits=bits[2]),dict(text='é!?',timestamp_bits=bits[3])]
        self.assertEqual(self.execute(rows,raw),expected)
        case=dict(tokens=[dict(text=text,timestamp_bits=b) for text,b in zip(texts,bits)])
        if self.oracle:self.assertEqual(original.observe(self.oracle,case)['words'],expected);type(self).original_calls+=2
        er,ep,em=expected_bytes(expected)
        for shift in range(1,9):
            r,p=Buffer(bytes([0x51])*shift+rows+b'\x52'),Buffer(bytes([0x53])*shift+raw+b'\x54')
            o,q,m=Buffer(shift+len(er)+17,fill=FILL),Buffer(shift+len(ep)+19,fill=FILL),Buffer(shift+16+23,fill=FILL)
            before=(r.bytes(),p.bytes())
            status=self.lib.pc_word_timestamps_write(offset(r,shift),len(rows),offset(p,shift),len(raw),
                offset(o,shift),len(er)+17,offset(q,shift),len(ep)+19,offset(m,shift),16+23);type(self).calls+=1
            self.assertEqual(status,0);self.assertEqual((r.bytes(),p.bytes()),before)
            for b,expected in ((o,er),(q,ep),(m,em)):
                self.assertEqual(b.bytes(),bytes([FILL])*shift+expected+bytes([FILL])*(b.size-shift-len(expected)))
            for b in (r,p,o,q,m):b.assert_canaries()

    def test_03_all_invalid_spans_utf8_and_admission_priority_are_atomic(self):
        for size in range(1,16):self.execute(bytes(size),b'a',ARGUMENT)
        for begin,size in ((2,0),(1,1),(0,2),(0xffffffff,0),(0,0xffffffff),(0xffffffff,0xffffffff)):
            self.execute(struct.pack('<IIQ',begin,size,0),b'a',ARGUMENT)
        for bad in [b'\xff',b'\x80',b'\xc0\x80',b'\xc2',b'\xe0\x80\x80',b'\xe2\x82',
                    b'\xed\xa0\x80',b'\xf0\x80\x80\x80',b'\xf4\x90\x80\x80',b'\xf5\x80\x80\x80',b'\xe2(\xa1']:
            self.execute(struct.pack('<IIQ',0,len(bad),0),bad,UTF8)
            self.execute(struct.pack('<IIQ',0,1,0)+struct.pack('<IIQ',1,len(bad),1),b'A'+bad,UTF8)
        self.assertEqual(self.execute(struct.pack('<IIQ',1,0,0),b'\xff'),[])
        self.assertEqual(self.execute(b'',b'\xff\x80'),[])
        self.execute(struct.pack('<IIQ',0,1,0)+struct.pack('<IIQ',2,0,0),b'\xff',ARGUMENT)
        for b,n in [(1,1),(0,1),(1,2)]:self.execute(struct.pack('<IIQ',b,n,0),'é!'.encode(),UTF8)
        huge=b'\xff'*524289;repeated=struct.pack('<IIQ',0,len(huge),0)*2
        self.execute(repeated,huge,PROFILE)
        self.execute(repeated+struct.pack('<IIQ',len(huge)+1,0,0),huge,ARGUMENT)

    def test_04_every_output_capacity_failure_and_exact_publication(self):
        case=dict(tokens=[dict(text=t,timestamp_bits=BITS[i]) for i,t in enumerate([' !',' é ',' !',' B ','。',' '])])
        rows,pool=pack(case);words=self.execute(rows,pool);er,ep,em=expected_bytes(words)
        for cap in (0,1,15):
            r,p,m=Buffer(rows),Buffer(pool),Buffer(cap,fill=FILL);before=[b.bytes() for b in (r,p,m)]
            self.assertEqual(self.invoke('size',[r,p,m]),SMALL);self.stable([r,p,m],before)
        sizes=[len(er),len(ep),16]
        for index in range(3):
            for capacity in sorted({0,1,sizes[index]-1}):
                n=list(sizes);n[index]=capacity
                buffers=[Buffer(rows),Buffer(pool)]+[Buffer(v,fill=FILL) for v in n]
                before=[b.bytes() for b in buffers]
                self.assertEqual(self.invoke('write',buffers),SMALL);self.stable(buffers,before)
        buffers=[Buffer(rows),Buffer(pool),Buffer(len(er),fill=FILL),Buffer(len(ep),fill=FILL),Buffer(16,fill=FILL)]
        self.assertEqual(self.invoke('write',buffers),0)
        self.assertEqual([b.bytes() for b in buffers[2:]],[er,ep,em])
        invalid=[Buffer(rows+b'\0'),Buffer(pool),Buffer(0),Buffer(0),Buffer(0)]
        self.assertEqual(self.invoke('write',invalid),ARGUMENT)

    def test_05_every_foreign_guard_and_read_only_alias_admission(self):
        rows,pool=pack(dict(tokens=[dict(text='A',timestamp_bits=0)]))
        for name in ('size','write'):
            buffers=[Buffer(rows),Buffer(pool)]+([Buffer(32)] if name=='size' else [Buffer(32),Buffer(32),Buffer(32)])
            normal=arguments(buffers);before=[b.bytes() for b in buffers]
            for i in range(len(buffers)):
                for pointer,length,wanted in [(normal[2*i],MAX+1,1),(None,1,2),(C.c_void_p(2**64-8),16,3)]:
                    args=normal.copy();args[2*i:2*i+2]=[pointer,length]
                    self.assertEqual(getattr(self.lib,'pc_word_timestamps_'+name)(*args),wanted<<32);type(self).calls+=1
            for i,j in itertools.combinations(range(len(buffers)),2):
                if j<2:continue
                args=normal.copy();args[2*j:2*j+2]=[normal[2*i],1]
                self.assertEqual(getattr(self.lib,'pc_word_timestamps_'+name)(*args),4<<32);type(self).calls+=1
            self.stable(buffers,before)
        combined=Buffer(struct.pack('<IIQ',8,1,65));o,q,m=Buffer(16),Buffer(1),Buffer(16)
        self.assertEqual(self.lib.pc_word_timestamps_write(combined.ptr,16,combined.ptr,16,o.ptr,16,q.ptr,1,m.ptr,16),0);type(self).calls+=1
        self.assertEqual(unpack(o.bytes(),q.bytes(),m.bytes()),[dict(text='A',timestamp_bits=65)])
        m=Buffer(16);self.assertEqual(self.lib.pc_word_timestamps_write(None,0,None,0,None,0,None,0,m.ptr,16),0);type(self).calls+=1
        self.assertEqual(m.bytes(),struct.pack('<IIII',1,0,0,0))
        adjacent=Buffer(rows+pool+bytes([FILL])*33)
        self.assertEqual(self.lib.pc_word_timestamps_write(adjacent.ptr,16,offset(adjacent,16),1,
            offset(adjacent,17),16,offset(adjacent,33),1,offset(adjacent,34),16),0);type(self).calls+=1
        self.assertEqual(adjacent.bytes(),rows+pool+struct.pack('<IIQ',0,1,0)+b'A'+struct.pack('<IIII',1,1,16,1))
        adjacent.assert_canaries()

    def test_06_maximum_repeated_span_work_and_every_ieee_bit_pattern_is_transport(self):
        text=b'123456789abcdef!';rows=struct.pack('<IIQ',0,16,0xfff0000000000001)*65536
        result=self.execute(rows,text)
        self.assertEqual(len(result),65536)
        self.assertTrue(all(row==dict(text=text.decode(),timestamp_bits=0xfff0000000000001) for row in result))
        changed=bytearray(rows);struct.pack_into('<I',changed,4,17)
        self.execute(bytes(changed),text+b'!',PROFILE)
        rng=random.Random(0x54494d45)
        for bits in list(BITS)+[rng.getrandbits(64) for _ in range(256)]:
            rows=struct.pack('<IIQ',0,1,bits)+struct.pack('<IIQ',1,1,bits^0xffffffffffffffff)
            self.assertEqual(self.execute(rows,b'A!'),[dict(text='A!',timestamp_bits=bits)])

    def test_07_no_allocation_even_when_all_allocations_are_refused(self):
        compiler=shutil.which('cc');self.assertIsNotNone(compiler)
        with tempfile.TemporaryDirectory(prefix='word-timestamps-noalloc-') as directory:
            directory=Path(directory);source=directory/'probe.c';library=directory/'probe.so';source.write_text(ALLOCATOR_C)
            subprocess.run([compiler,'-shared','-fPIC','-O2','-fno-builtin','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],capture_output=True,text=True,check=True)
            result=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--allocation-probe'],
                env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1])),
                capture_output=True,text=True,timeout=60)
            self.assertEqual(result.returncode,0,result.stdout+result.stderr)
            report=json.loads(result.stdout);self.assertEqual(report['status'],'PASS')
            self.assertEqual((report['allocation_requests'],report['frees']),(0,0));self.assertEqual(report['positive_control'],True)
            print(json.dumps(report),flush=True)

    def test_08_complete_native_closure_and_deterministic_author(self):
        from native import _build
        assembled,inputs=_build.module_inputs(HIA_ROOT/'text/word_timestamps.hia',HIA_ROOT)
        lines=assembled.decode().splitlines()
        self.assertEqual({x['module'] for x in inputs},{'protocol/utf8','text/markup','text/alnum','text/word_timestamps'})
        self.assertEqual(sum(s.startswith('fn ') for s in lines),64);self.assertLessEqual(len(lines),16384)
        self.assertLessEqual(max(s.count(':') for s in lines if s.startswith('block ')),16)
        claims=self.lib.hia_receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
        for key in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used','rust_reference_required'):self.assertFalse(claims[key])
        imports=subprocess.check_output(['nm','-D','--undefined-only',str(self.lib.hia_artifact)],text=True)
        self.assertEqual({s.split()[-1].split('@')[0] for s in imports.splitlines() if s.strip()},{'abort','memcpy'})
        self.assertNotIn('runtimecall',assembled.decode());self.assertNotIn('buffer.try_new',assembled.decode());self.assertNotIn('buffer.new(',assembled.decode())
        hepta=os.environ.get('PIPECAT_HEPTA_ROOT')
        if hepta:
            run=subprocess.run([sys.executable,'-I','-B',str(HIA_ROOT/'text/generate_word_timestamps.py'),'--hepta',hepta,'--check'],capture_output=True,text=True,timeout=120)
            self.assertEqual(run.returncode,0,run.stdout+run.stderr);self.assertEqual(json.loads(run.stdout)['closure_functions'],64)
        print(json.dumps(dict(word_timestamps_direct_native=True,generator_reproduced=bool(hepta))),flush=True)

    def test_09_source_bound_original_fixture_rejects_input_output_and_receipt_mutations(self):
        control=fixture()
        def change_output(value):
            row=next(row for row in value['observations'] if row['result']['words'])
            row['result']['words'][0]['timestamp_bits']^=1
        mutators=[lambda v:v.__setitem__('schema','wrong'),lambda v:v.__setitem__('cases_sha256','00'*32),
            lambda v:v['observations'][0].__setitem__('input_sha256','00'*32),lambda v:v['observations'].pop(),
            lambda v:v['receipt'].__setitem__('bridge_sha256','00'*32),lambda v:v['receipt'].__setitem__('builder_sha256','00'*32),
            lambda v:v['receipt']['source_snapshot'][0].__setitem__('sha256','00'*32),
            lambda v:v['receipt']['support_sha256'].__setitem__('word_timestamps_cases.py','00'*32),
            lambda v:v['receipt']['execution'].__setitem__('original_merge_calls',0),
            lambda v:v['receipt']['execution'].__setitem__('observations_sha256','00'*32),change_output,
            lambda v:v['observations'][0]['result'].__setitem__('input_tokens',1)]
        for mutate in mutators:
            value=copy.deepcopy(control);mutate(value)
            with self.assertRaises(ValueError):original.validate_fixture(value)

ALLOCATOR_C=r'''
#include <stddef.h>
#include <stdint.h>
extern void *__libc_malloc(size_t);
extern void *__libc_calloc(size_t,size_t);
extern void *__libc_realloc(void*,size_t);
extern void __libc_free(void*);
static __thread int armed;
static __thread uint64_t requests,frees;
void *malloc(size_t n){if(armed){requests++;return NULL;}return __libc_malloc(n);}
void *calloc(size_t n,size_t s){if(armed){requests++;return NULL;}return __libc_calloc(n,s);}
void *realloc(void *p,size_t n){if(armed){requests++;return NULL;}return __libc_realloc(p,n);}
void free(void *p){if(armed)frees++;__libc_free(p);}
typedef uint64_t (*S)(const void*,uint64_t,const void*,uint64_t,void*,uint64_t);
typedef uint64_t (*W)(const void*,uint64_t,const void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t timestamps_noalloc(void *fn,const uint64_t *a,uint64_t sizing,uint64_t *stats){
 requests=frees=0;armed=1;
 uint64_t result=sizing?((S)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(void*)(uintptr_t)a[4],a[5]):
 ((W)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],(void*)(uintptr_t)a[8],a[9]);
 armed=0;stats[0]=requests;stats[1]=frees;return result;
}
uint64_t timestamps_positive_control(void){
 requests=frees=0;armed=1;void *a=malloc(17);void *b=calloc(2,17);void *c=realloc(NULL,17);armed=0;
 return a==NULL&&b==NULL&&c==NULL&&requests==3;
}
'''

def allocation_probe():
    lib=load_module('text/word_timestamps');observer=C.CDLL(None)
    control=observer.timestamps_positive_control;control.restype=C.c_uint64
    assert control()==1,'allocation refusal positive control failed'
    call=observer.timestamps_noalloc
    call.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.POINTER(C.c_uint64)];call.restype=C.c_uint64
    samples=[(b'',b'',0),(struct.pack('<IIQ',0,1,0),b'A',0),
        (struct.pack('<IIQ',0,4,0x7ff0000000000001)+struct.pack('<IIQ',4,1,0),b' A\t !',0),
        (b'\0',b'',ARGUMENT),(struct.pack('<IIQ',0,1,0),b'\xff',UTF8),
        (struct.pack('<IIQ',0,524289,0)*2,b'A'*524289,PROFILE)]
    count=0
    for raw,pool,wanted in samples:
        for sizing in (False,True):
            for small in (False,True):
                buffers=[Buffer(raw),Buffer(pool)]+([Buffer(0 if small else 16,fill=FILL)] if sizing else
                    [Buffer(0 if small else 64,fill=FILL),Buffer(0 if small else 64,fill=FILL),Buffer(0 if small else 16,fill=FILL)])
                before=[b.bytes() for b in buffers];argv=(C.c_uint64*10)(*(list(itertools.chain.from_iterable((b.ptr.value,b.size) for b in buffers))+[0]*(10-len(buffers)*2)))
                stats=(C.c_uint64*2)();fn=getattr(lib,'pc_word_timestamps_'+('size' if sizing else 'write'))
                result=call(C.cast(fn,C.c_void_p),argv,int(sizing),stats)
                expected=wanted if wanted else SMALL if small else 0
                assert result==expected,(raw[:16],sizing,small,hex(result),hex(expected))
                assert list(stats)==[0,0],list(stats)
                for i,b in enumerate(buffers):
                    b.assert_canaries()
                    if i<2 or result:assert b.bytes()==before[i]
                count+=1
    print(json.dumps(dict(status='PASS',paths=count,positive_control=True,allocation_requests=0,frees=0)),flush=True)

if __name__=='__main__':
    if sys.argv[1:]==['--allocation-probe']:allocation_probe()
    else:unittest.main()
