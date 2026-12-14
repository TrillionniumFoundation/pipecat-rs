"""Borrowed native telephony parsing; mandatory unchanged-Rust corpus."""
import argparse
import base64
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import unittest
import zlib
from native import Buffer, load_module

ROOT = Path(__file__).resolve().parents[2]
E, MAX = 0x80000000, 1 << 20
GOLDEN = Path(__file__).with_name('fixtures') / 'telephony_parse_original.json'
CONFIGS = [(0,8000,0),(1,8000,0),(2,8000,0),(2,8000,1),(3,16000,2),(4,8000,2),(4,16000,2)]
KEYS = [('streamSid','sequenceNumber','callSid','accountSid','mediaFormat','sampleRate'),
        ('streamId','sequenceNumber','callId','accountId','mediaFormat','sampleRate'),
        ('stream_id','sequence_number','call_control_id','user_id','media_format','sample_rate'),
        ('stream_id','sequenceNumber','callId','accountId','mediaFormat','sampleRate'),
        ('stream_sid','sequenceNumber','call_sid','account_sid','media_format','sample_rate')]
SOURCES = {'telephony':'rust/crates/pipecat-protocol/src/telephony.rs',
           'rtvi':'rust/crates/pipecat-protocol/src/rtvi.rs',
           'protocol':'rust/crates/pipecat-protocol/src/lib.rs',
           'g711':'rust/crates/pipecat-audio/src/g711.rs',
           'pcm':'rust/crates/pipecat-audio/src/pcm.rs','lock':'rust/Cargo.lock',
           'bridge':'hia/tests/telephony_parse_oracle.rs'}

def case(cfg, value, *, stream='stream', binary=0, limit=MAX, ascii=False):
    if isinstance(value, bytes):
        wire = value
    else:
        wire = json.dumps(value,ensure_ascii=ascii,separators=(',',':')).encode()
    return (tuple(cfg),stream.encode() if isinstance(stream,str) else stream,wire,binary,limit)

def digest(item):
    cfg,ident,wire,binary,limit=item
    fixed=struct.pack('<IIIQQQQ',*cfg,binary,limit,len(ident),len(wire))
    return hashlib.sha256(fixed+ident+wire).hexdigest()

def corpus():
    values=[None,False,True,0,-1,1,1.0,'',[],{},'abc']
    numbers=[None,False,0,1,2,2**64-1,2**64,-1,-0.0,1.0,1.5,'','0','01','00002',
             str(2**64-1),str(2**64),'+1','-1',' 1','1 ','1.0','1e0','١','１',[],{}]
    events=['connected','start','media','dtmf','mark','stop','error','playedStream',
            'clearedAudio','websocket:connected','websocket:dtmf','websocket:cleared',
            'websocket:notify','unknown','', '媒介']
    for cfg in CONFIGS:
        p,rate,enc=cfg;sk,sq,ck,ak,fk,rk=KEYS[p]
        event='websocket:connected' if p==3 else 'connected'
        for evt in events:
            for binary in (0,1):
                yield case(cfg,{'event':evt,sk:'stream'},binary=binary)
        for v in values:
            yield case(cfg,v)
            yield case(cfg,{'event':v})
            yield case(cfg,{'event':event,sk:v})
            for field in ('protocol','version','content-type'):
                yield case(cfg,{'event':event,field:v})
        for v in numbers:
            yield case(cfg,{'event':event,sq:v})
            yield case(cfg,{'event':'dtmf','dtmf':{'digit':'1'},'duration':v})
            for field in ('chunk','timestamp'):
                yield case(cfg,{'event':'media','media':{'payload':'AAA=',field:v}})
        for ident in ('stream','雪𝄞\0"\\','', 'different'):
            yield case(cfg,{'event':'unknown',sk:ident,sq:'0001'})
            yield case(cfg,{'event':event,sk:ident},stream=ident or 'stream')
        for nested in (None,{},[],{'x':1},False):
            yield case(cfg,{'event':'start','start':nested,sk:'stream'})
            yield case(cfg,{'event':'stop','stop':nested})
        for ident in (None,'stream','different','雪𝄞\0"\\'):
            start={} if ident is None else {sk:ident}
            yield case(cfg,{'event':'start','start':start})
            yield case(cfg,{'event':'start',sk:'stream','start':start})
        for name in ('PCMU','PCMA','audio/x-mulaw','audio/x-alaw','L16','PCM16','pcm16','',None,7):
            for r in (None,0,rate,rate+1,str(rate),2**32,1.0):
                fmt={'encoding':name,rk:r,'channels':1}
                yield case(cfg,{'event':'start','start':{sk:'stream',fk:fmt}})
        for field in ('tracks','customParameters',ck,ak,fk):
            for v in values+[ ['inbound','outbound','雪'],{'a':'b'},['ok',None] ]:
                yield case(cfg,{'event':'start','start':{sk:'stream',field:v}})
        for ch in numbers+[65535,65536]:
            yield case(cfg,{'event':'start','start':{sk:'stream',fk:{'channels':ch}}})
        for payload in ('','AA==','AAA=','AAAA','////','AB==','AA','AA=','AA===','A===','====',
                        ' AA==','AA==\n','_w==','AA==AA==',None,1,[],{}):
            yield case(cfg,{'event':'media','media':{'payload':payload}})
        for digit in list('0123456789*#')+['A','10','',None,True,False,-1,-0.0,1.0,1,9,10,{},[]]:
            evt='websocket:dtmf' if p==3 else 'dtmf'
            for nested in (False,True):
                obj={'event':evt,'duration':'00025'}
                if nested:obj['dtmf']={'digit':digit,'track':'inbound'}
                else:obj['digit']=digit
                yield case(cfg,obj)
        for v in values:
            yield case(cfg,{'event':'mark','mark':{'name':v}})
            yield case(cfg,{'event':'playedStream','name':v})
            yield case(cfg,{'event':'websocket:notify','payload':v})
            yield case(cfg,{'event':'error','payload':v})
        for text in (b'',b' ',b'null',b'{}',b'[]',b'{',b'{"event":"connected",}',
                     b'{"event":"connected","x":1e400}',b'{"event":"connected","x":"\\ud800"}',
                     b'{"event":"connected","x":"\\ud834\\udd1e"}',b'{"event":"connected","x":"\xff"}'):
            yield case(cfg,text)
        if p!=3:
            yield case(cfg,b'{"event":"wrong","ev\\u0065nt":"connected"}')
            yield case(cfg,b'{"event":"connected","protocol":null,"pr\\u006ftocol":"ok"}')
            yield case(cfg,b'{"event":"connected","protocol":"ok","pr\\u006ftocol":null}')
        for n in (123,124,125,126,127,128):
            yield case(cfg,b'{"event":"unknown","x":'+b'['*n+b'0'+b']'*n+b'}')
    rng=random.Random(246019)
    for i in range(1600):
        cfg=rng.choice(CONFIGS);p,rate,enc=cfg;sk,sq,ck,ak,fk,rk=KEYS[p]
        ident=rng.choice(['stream','雪𝄞','quote"\\\0'])
        k=rng.randrange(10)
        event=['connected','start','media','dtmf','mark','stop','clearedAudio',
               'websocket:notify','error','unknown'][k]
        if p==3:
            event={0:'websocket:connected',3:'websocket:dtmf',6:'websocket:cleared',
                   7:'websocket:notify'}.get(k,event)
        obj={'event':event,sk:ident,sq:rng.choice([1,'0002',2**64-1])}
        if k==0:obj.update(protocol='p',version='2.2.0',**{'content-type':'audio/l16'})
        elif k==1:obj['start']={sk:ident,ck:'call',ak:'account','tracks':['a','雪'],
                               'customParameters':{'n':1,'flag':True},fk:{rk:rate,'channels':'1'}}
        elif k==2:obj['media']={'payload':base64.b64encode(rng.randbytes(rng.randrange(1,100))).decode(),
                               'track':'inbound','chunk':i,'timestamp':str(i*20)}
        elif k==3:obj['dtmf']={'digit':rng.choice(list('0123456789*#')),'track':'outbound'}
        elif k==4:
            if p==1:obj.update(event='playedStream',name='marker')
            else:obj['mark']={'name':'marker'}
        elif k==5:obj['stop']={'reason':'complete','n':i}
        elif k in (7,8):obj['payload']={'a':[None,True,'雪',i]}
        if rng.randrange(4)==0:obj[rng.choice([sk,sq,'event'])]=rng.choice(values)
        yield case(cfg,obj,stream=ident,binary=int(p!=3 and i%3==0),ascii=bool(i%2))

def decode_fields(item, raw):
    cfg,ident,wire,binary,limit=item
    w=struct.unpack('<32Q',raw[:256]);p,kind,flags,seq,enc,rate,channels,length=w[:8]
    assert p==cfg[0] and enc==cfg[2] and rate==cfg[1] and channels==1 and w[28:]==(0,)*4
    assert flags & ~7==0 and bool(flags&4)==bool(binary)
    def value(word,default=None):
        span=w[word]
        if not span:return default
        a,b=span&0xffffffff,span>>32
        assert 0<=a<b<=len(wire)
        return json.loads(wire[a:b])
    stream=value(10)
    assert bool(flags&1)==(stream is not None)
    common={'provider':p,'stream_id':stream,'sequence':seq if flags&2 else None,'kind':kind}
    if kind==0:data={'protocol':value(23),'version':value(24),'content_type':value(25)}
    elif kind==1:data={'stream_id':stream,'call_id':value(21),'account_id':value(22),
                      'encoding':enc,'sample_rate':rate,'channels':channels,'tracks':value(19,[]),
                      'custom_parameters':value(20,{}),'metadata':value(11,{})}
    elif kind==2:
        audio=wire if p==3 and binary else base64.b64decode(value(18),validate=True)
        assert len(audio)==length
        if p==3 and binary:assert w[18]==len(wire)<<32 and w[8]==w[9]==0
        data={'audio':list(audio),'encoding':enc,'sample_rate':rate,'channels':channels,
              'track':value(12),'chunk':w[14] if w[13]&1 else None,
              'timestamp_ms':w[15] if w[13]&2 else None}
    elif kind==3:data={'digit':'0123456789*#'[w[17]-1],'track':value(12),
                      'duration_ms':w[16] if w[13]&4 else None}
    elif kind==4:data={'name':value(26)}
    elif kind==5:data={'metadata':value(11,{})}
    elif kind==6:data={}
    elif kind in (7,8):data={'payload':value(18)}
    else:data={'event':value(8),'message':value(9)}
    common['data']=data
    return common


class Original:
    def __init__(self,path):
        self.path=Path(path).resolve()
        self.receipt=json.loads((self.path.parents[2]/'oracle-build.json').read_text())
        assert hashlib.sha256(self.path.read_bytes()).hexdigest()==self.receipt['library_sha256']
        for name,path in SOURCES.items():
            assert hashlib.sha256((ROOT/path).read_bytes()).hexdigest()==self.receipt['inputs'][name],name
        self.lib=C.CDLL(str(self.path))
        self.fn=self.lib.pc_tel_parse_original
        self.fn.argtypes=[C.c_uint32,C.c_void_p,C.c_uint64,C.c_uint32,C.c_uint32,C.c_uint64,
                          C.c_void_p,C.c_uint64,C.c_uint32,C.c_void_p,C.c_uint64]
        self.fn.restype=C.c_uint64
        self.calls=0
    def parse(self,item):
        cfg,stream,wire,binary,limit=item
        ident,source=Buffer(stream),Buffer(wire)
        out=Buffer(max(4096,len(wire)*8+512),fill=0xcc)
        result=self.fn(cfg[0],ident.ptr,ident.size,cfg[1],cfg[2],limit,
                       source.ptr,source.size,binary,out.ptr,out.size)
        self.calls+=1
        for b in (ident,source,out):b.assert_canaries()
        if result&E:
            assert out.bytes()==b'\xcc'*out.size
            return {'status':result}
        return {'status':0,'value':json.loads(out.bytes()[:result])}

def write_golden(path):
    original=Original(path);rows=[]
    for item in corpus():
        result=original.parse(item)
        rows.append([digest(item),result['status'],result.get('value')])
    raw=json.dumps(rows,separators=(',',':'),ensure_ascii=True).encode()
    content={'schema':'pipecat.telephony.parse.original.v1','cases':len(rows),
             'inputs':original.receipt['inputs'],'library_sha256':original.receipt['library_sha256'],
             'rustc':original.receipt['rustc'],'cargo':original.receipt['cargo'],
             'encoding':'zlib+base64+json','raw_sha256':hashlib.sha256(raw).hexdigest(),
             'data':base64.b64encode(zlib.compress(raw,9)).decode()}
    GOLDEN.parent.mkdir(exist_ok=True)
    GOLDEN.write_text(json.dumps(content,indent=2)+'\n')
    print(json.dumps({'original_calls':original.calls,'cases':len(rows),'raw_bytes':len(raw),
                      'fixture_bytes':GOLDEN.stat().st_size}))

class TelephonyParseNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module('protocol/telephony_parse')
        cls.native_calls=0
        cls.original=Original(os.environ['PIPECAT_TELEPHONY_PARSE_ORACLE']) if os.environ.get('PIPECAT_TELEPHONY_PARSE_ORACLE') else None
        manifest=json.loads(GOLDEN.read_text())
        assert manifest['schema']=='pipecat.telephony.parse.original.v1'
        for name,path in SOURCES.items():
            assert hashlib.sha256((ROOT/path).read_bytes()).hexdigest()==manifest['inputs'][name],name
        raw=zlib.decompress(base64.b64decode(manifest['data'],validate=True))
        assert hashlib.sha256(raw).hexdigest()==manifest['raw_sha256']
        cls.golden=json.loads(raw)
        assert len(cls.golden)==manifest['cases']

    def check(self,item,expected,*,work_size=None,fields_size=269,output_size=279,compare=True):
        cfg,stream,wire,binary,limit=item
        ident,source=Buffer(stream),Buffer(wire)
        work=Buffer(max(32,len(wire)) if work_size is None else work_size,fill=0xa6)
        fields,out=Buffer(fields_size,fill=0xb7),Buffer(output_size,fill=0xcc)
        args=(cfg[0],ident.ptr,ident.size,cfg[1],cfg[2],limit,source.ptr,source.size,binary,
              work.ptr,work.size,fields.ptr,fields.size,out.ptr,out.size)
        result=self.lib.pc_telephony_parse(*args)
        self.assertEqual(result,expected['status'],(cfg,binary,limit,wire[:250]))
        if result==0:
            actual=decode_fields(item,out.bytes())
            if 'value' in expected:self.assertEqual(actual,expected['value'],(cfg,wire[:250]))
            self.assertEqual(out.bytes()[256:],b'\xcc'*(out.size-256))
            self.assertEqual(fields.bytes()[:256],out.bytes()[:256])
        else:
            self.assertEqual(out.bytes(),b'\xcc'*out.size)
        if fields.size>=256:self.assertEqual(fields.bytes()[256:],b'\xb7'*(fields.size-256))
        self.assertEqual(source.bytes(),wire);self.assertEqual(ident.bytes(),stream)
        for b in (ident,source,work,fields,out):b.assert_canaries()
        type(self).native_calls+=1
        if self.original and compare:
            original=self.original.parse(item)
            self.assertEqual(original,expected,(cfg,wire[:250]))
        return out.bytes()

    def test_mandatory_original_corpus(self):
        items=list(corpus());self.assertEqual(len(items),len(self.golden))
        for index,(item,row) in enumerate(zip(items,self.golden)):
            self.assertEqual(digest(item),row[0],index)
            expected={'status':row[1]}
            if row[1]==0:expected['value']=row[2]
            with self.subTest(case=index):self.check(item,expected)

    def test_config_resource_and_transactional_output(self):
        good=case(CONFIGS[0],{'event':'connected'})
        for cfg in [(5,8000,0),(0,8001,0),(0,8000,1),(2,8000,2),(3,0,2),(4,8000,0)]:
            self.check((cfg,*good[1:]),{'status':E+1})
        for ident,status in [(b'',E+1),(b'\xff',E+8)]:
            self.check((good[0],ident,*good[2:]),{'status':status})
        self.check((good[0],*good[1:3],2,MAX),{'status':E+1})
        for n in (0,1,31):
            self.check(good,{'status':E+3},work_size=n,compare=False)
        for n in (0,8,255):
            self.check(good,{'status':E+3},fields_size=n,compare=False)
        for n in (0,1,127,255):
            self.check(good,{'status':E+11},output_size=n,compare=False)
        self.check(good,{'status':0,'value':{'provider':0,'stream_id':None,'sequence':None,
            'kind':0,'data':{'protocol':None,'version':None,'content_type':None}}},output_size=256,fields_size=256)
        for limit in (0,len(good[2])-1):
            self.check((*good[:4],limit),{'status':E+2})
        self.check((*good[:4],len(good[2])),{'status':0},compare=False)

    def test_binary_vonage_full_extent_and_alignment(self):
        cfg=(3,48000,2)
        for n in (0,1,2,3,64,65536,MAX):
            item=case(cfg,bytes(i%256 for i in range(n)),binary=1)
            if n%2:expected={'status':E+10}
            else:
                expected={'status':0,'value':{'provider':3,'stream_id':None,'sequence':None,'kind':2,
                    'data':{'audio':list(item[2]),'encoding':2,'sample_rate':48000,'channels':1,
                            'track':None,'chunk':None,'timestamp_ms':None}}}
            self.check(item,expected,work_size=0,compare=n<100000)
        self.check(case(cfg,b'\0\0',stream=b'\xff',binary=1),{'status':0},work_size=0,compare=False)
        self.check(case(cfg,b'\0',binary=1,limit=0),{'status':E+2},work_size=0)

    def test_duplicate_decoded_keys_and_stream_equivalence(self):
        pairs=[
            (b'{"event":"start","streamSid":"a","start":{"streamSid":"\\u0061"}}',b'a',0),
            ('{"event":"start","streamSid":"雪𝄞","start":{"streamSid":"\\u96ea\\ud834\\udd1e"}}'.encode(),'雪𝄞'.encode(),0),
            (b'{"event":"start","streamSid":"ab","start":{"streamSid":"a"}}',b'ab',E+7),
            (b'{"event":"start","streamSid":"a","start":{"streamSid":"ab"}}',b'a',E+7),
            (b'{"event":"connected","streamSid":null,"stream\\u0053id":"a"}',b'a',0),
            (b'{"event":"connected","streamSid":"a","stream\\u0053id":null}',b'a',E+4),
            (b'{"event":"unknown","streamSid":"other"}',b'a',0),
        ]
        for wire,ident,status in pairs:
            item=case(CONFIGS[0],wire,stream=ident)
            expected=self.original.parse(item) if self.original else {'status':status}
            self.assertEqual(expected['status'],status);self.check(item,expected,compare=False)

    def test_number_spelling_and_error_precedence(self):
        for word,status in [(b'1',0),(b'1.0',E+4),(b'1e0',E+4),(b'-0',E+4),
                            (b'18446744073709551615',0),(b'18446744073709551616',E+4),
                            (b'"\\u0030\\u0030\\u0031"',0),(b'1e400',E+8)]:
            item=case(CONFIGS[0],b'{"event":"unknown","sequenceNumber":'+word+b'}')
            expected=self.original.parse(item) if self.original else {'status':status}
            self.assertEqual(expected['status'],status);self.check(item,expected,compare=False)
        tests=[
          (CONFIGS[0],{'event':'media','streamSid':'wrong','media':{'payload':'AA','track':1}},E+9),
          (CONFIGS[0],{'event':'media','streamSid':'wrong','media':{'payload':'AA==','track':1}},E+4),
          (CONFIGS[-1],{'event':'media','media':{'payload':'AA==','track':1}},E+10),
          (CONFIGS[0],{'event':'start','start':{'streamSid':'wrong','tracks':None}},E+8),
          (CONFIGS[0],{'event':'start','streamSid':'one','start':{'streamSid':'two','tracks':None}},E+7),
          (CONFIGS[0],{'event':'unknown','sequenceNumber':0,'streamSid':'wrong'},E+4),
          ((3,16000,2),{'event':'websocket:dtmf','digit':None,'dtmf':{'digit':'1'}},E+4),
          ((3,16000,2),{'event':'websocket:dtmf','digit':'1','dtmf':None},E+4),
        ]
        for cfg,wire,status in tests:
            item=case(cfg,wire)
            expected=self.original.parse(item) if self.original else {'status':status}
            self.assertEqual(expected['status'],status);self.check(item,expected,compare=False)

    def test_all_dtmf_keys_and_escaped_fields(self):
        for cfg in CONFIGS:
            p=cfg[0];evt='websocket:dtmf' if p==3 else 'dtmf'
            for d in '0123456789*#':
                item=case(cfg,{'event':evt,'dtmf':{'digit':d,'track':'雪'},'duration':'0000'},ascii=True)
                expected={'status':0,'value':{'provider':p,'stream_id':None,'sequence':None,'kind':3,
                    'data':{'digit':d,'track':'雪','duration_ms':0}}}
                self.check(item,expected)

    def test_foreign_descriptor_guards(self):
        ident,wire,work,fields,out=Buffer(b'stream'),Buffer(b'{"event":"connected"}'),Buffer(64),Buffer(256),Buffer(256)
        args=[0,ident.ptr,ident.size,8000,0,MAX,wire.ptr,wire.size,0,work.ptr,work.size,fields.ptr,fields.size,out.ptr,out.size]
        for index in (2,7,10,12,14):
            a=args.copy();a[index]=MAX+1
            self.assertEqual(self.lib.pc_telephony_parse(*a),1<<32)
        for index in (1,6,9,11,13):
            a=args.copy();a[index]=0
            self.assertEqual(self.lib.pc_telephony_parse(*a),2<<32)
            a=args.copy();a[index]=(1<<64)-4
            self.assertEqual(self.lib.pc_telephony_parse(*a),3<<32)
        a=args.copy();a[11]=out.ptr
        self.assertEqual(self.lib.pc_telephony_parse(*a),4<<32)
        a=args.copy();a[13]=wire.ptr;a[14]=wire.size
        self.assertEqual(self.lib.pc_telephony_parse(*a),4<<32)
        for b in (ident,wire,work,fields,out):b.assert_canaries()

    @classmethod
    def tearDownClass(cls):
        if os.environ.get('PIPECAT_TELEPHONY_PARSE_REPORT'):
            Path(os.environ['PIPECAT_TELEPHONY_PARSE_REPORT']).write_text(json.dumps({
                'schema':'pipecat.hia.telephony-parse-execution.v1','native_calls':cls.native_calls,
                'original_calls':cls.original.calls if cls.original else 0,
                'mandatory_original_cases':len(cls.golden)},indent=2)+'\n')

if __name__=='__main__':
    parser=argparse.ArgumentParser(add_help=False);parser.add_argument('--write-golden')
    options,rest=parser.parse_known_args()
    if options.write_golden:write_golden(options.write_golden)
    else:unittest.main(argv=[__file__,*rest])
