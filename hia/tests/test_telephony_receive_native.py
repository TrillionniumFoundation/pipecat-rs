"""Atomic native wire-to-session ownership; original parser corpus and live Rust."""
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import unittest
import base64
import zlib
from native import Buffer,load_module
from test_telephony_parse_native import CONFIGS,GOLDEN,SOURCES,case,corpus,digest,decode_fields
from test_telephony_session_native import ReferenceSession,packet
ROOT=Path(__file__).resolve().parents[2]
E,P,S,O,MAX=0x80000000,0x81000000,0x82000000,0x83000000,1<<20

class OriginalReceive:
    def __init__(self,path):
        path=Path(path).resolve();receipt=json.loads((path.parents[2]/'oracle-build.json').read_text())
        assert hashlib.sha256(path.read_bytes()).hexdigest()==receipt['library_sha256']
        for name,file in dict(SOURCES,bridge='hia/tests/telephony_receive_oracle.rs').items():
            assert hashlib.sha256((ROOT/file).read_bytes()).hexdigest()==receipt['inputs'][name],name
        self.lib=C.CDLL(str(path));self.calls=0
        self.lib.pc_tel_receive_original_new.argtypes=[C.c_uint32,C.c_void_p,C.c_uint64,
            C.c_uint32,C.c_uint32,C.c_uint64,C.c_uint32]
        self.lib.pc_tel_receive_original_new.restype=C.c_void_p
        self.lib.pc_tel_receive_original_free.argtypes=[C.c_void_p]
        self.lib.pc_tel_receive_original_free.restype=None
        self.lib.pc_tel_receive_original_accept.argtypes=[C.c_void_p,C.c_void_p,C.c_uint64,
            C.c_uint32,C.c_void_p,C.c_uint64,C.POINTER(C.c_uint64)]
        self.lib.pc_tel_receive_original_accept.restype=C.c_uint64
        self.lib.pc_tel_receive_original_snapshot.argtypes=[C.c_void_p,C.c_void_p]
        self.lib.pc_tel_receive_original_snapshot.restype=None
    def new(self,cfg,ident,limit,policy):
        p,r,e=cfg;b=Buffer(ident)
        host=self.lib.pc_tel_receive_original_new(p,b.ptr,b.size,r,e,limit,policy)
        assert host;return host
    def accept(self,host,wire,binary):
        source,out=Buffer(wire),Buffer(max(4096,len(wire)*8+512),fill=0xcc);length=C.c_uint64()
        result=self.lib.pc_tel_receive_original_accept(host,source.ptr,source.size,binary,
            out.ptr,out.size,C.byref(length));self.calls+=1
        source.assert_canaries();out.assert_canaries()
        if result&E:
            assert length.value==0 and out.bytes()==b'\xcc'*out.size
            return result,None
        return result,json.loads(out.bytes()[:length.value])
    def snapshot(self,host):
        out=Buffer(40);self.lib.pc_tel_receive_original_snapshot(host,out.ptr)
        out.assert_canaries();return struct.unpack('<5Q',out.bytes())

class TelephonyReceiveNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module('protocol/telephony_receive');cls.native_steps=0
        cls.original=OriginalReceive(os.environ['PIPECAT_TELEPHONY_RECEIVE_ORACLE']) if os.environ.get('PIPECAT_TELEPHONY_RECEIVE_ORACLE') else None
        fixture=json.loads(GOLDEN.read_text())
        for name,file in SOURCES.items():
            assert hashlib.sha256((ROOT/file).read_bytes()).hexdigest()==fixture['inputs'][name]
        raw=zlib.decompress(base64.b64decode(fixture['data'],validate=True))
        assert hashlib.sha256(raw).hexdigest()==fixture['raw_sha256']
        cls.golden=json.loads(raw)

    def new(self,cfg,policy=2,ident=b'stream',limit=MAX):
        p,r,e=cfg;identity=Buffer(ident)
        required=self.lib.pc_telephony_receive_state_bytes(p,len(ident))
        self.assertEqual(required,96 if p==3 else 96+len(ident))
        state=Buffer(required+9,fill=0xcc)
        self.assertEqual(self.lib.pc_telephony_receive_init(state.ptr,state.size,p,policy,
            identity.ptr,identity.size,r,e,limit),0)
        self.assertEqual(state.bytes()[48:56],b'HIRECV01')
        normalized=int(p<=1) if policy==2 else policy
        owner={'state':state,'identity':identity,'id':ident,'cfg':cfg,'limit':limit,
               'model':ReferenceSession(p,normalized),'immutable':state.bytes()[48:],'host':None}
        if self.original:
            owner['host']=self.original.new(cfg,ident,limit,policy)
            self.addCleanup(self.original.lib.pc_tel_receive_original_free,owner['host'])
        self.check_state(owner);return owner

    def check_state(self,owner):
        state=owner['state'];out=Buffer(81,fill=0xdd)
        self.assertEqual(self.lib.pc_telephony_receive_snapshot(state.ptr,state.size,out.ptr,out.size),0)
        wanted=owner['model'].fields()+(owner['cfg'][1],owner['cfg'][2],owner['limit'],
                0 if owner['cfg'][0]==3 else len(owner['id']))
        self.assertEqual(struct.unpack('<9Q',out.bytes()[:72]),wanted)
        self.assertEqual(out.bytes()[72:],b'\xdd'*9)
        self.assertEqual(state.bytes()[48:],owner['immutable'])
        if self.original:
            self.assertEqual(self.original.snapshot(owner['host']),owner['model'].fields())
        state.assert_canaries();out.assert_canaries()

    def step(self,owner,wire,binary,expected_parse,full=True):
        if expected_parse['status']:
            wanted=P|(expected_parse['status']&0x7fffffff)
        else:
            value=expected_parse['value']
            wanted=owner['model'].step(value['kind'],value['sequence'])
            if wanted&E:wanted=S|(wanted&0x7fffffff)
        state=owner['state'];before=state.bytes()
        identity=owner['identity'];source=Buffer(wire)
        work=Buffer(max(32,len(wire)),fill=0xa6)
        fields,parsed,out=Buffer(263,fill=0xb7),Buffer(269,fill=0xc8),Buffer(273,fill=0xdd)
        result=self.lib.pc_telephony_receive_accept(state.ptr,state.size,identity.ptr,identity.size,
            source.ptr,source.size,binary,work.ptr,work.size,fields.ptr,fields.size,
            parsed.ptr,parsed.size,out.ptr,out.size)
        self.assertEqual(result,wanted,(owner['cfg'],wire[:240],owner['model']))
        if result&E:
            self.assertEqual(state.bytes(),before);self.assertEqual(out.bytes(),b'\xdd'*out.size)
        else:
            item=(owner['cfg'],owner['id'],wire,binary,owner['limit'])
            actual=decode_fields(item,out.bytes())
            if full:self.assertEqual(actual,expected_parse['value'])
            else:
                self.assertEqual(actual['kind'],expected_parse['value']['kind'])
                self.assertEqual(actual['sequence'],expected_parse['value']['sequence'])
            self.assertEqual(out.bytes()[256:],b'\xdd'*17)
        if self.original:
            original,original_value=self.original.accept(owner['host'],wire,binary)
            self.assertEqual(original,result,(owner['cfg'],wire[:240]))
            if not result&E:self.assertEqual(original_value,actual)
        for b in (identity,source,work,fields,parsed,out):b.assert_canaries()
        self.assertEqual(source.bytes(),wire);self.assertEqual(identity.bytes(),owner['id'])
        self.assertEqual(fields.bytes()[256:],b'\xb7'*7)
        self.assertEqual(parsed.bytes()[256:],b'\xc8'*13)
        self.check_state(owner);type(self).native_steps+=1
        return result

    def test_mandatory_original_parser_corpus_through_owned_sessions(self):
        items=list(corpus());self.assertEqual(len(items),len(self.golden))
        owner=None
        for i,(item,row) in enumerate(zip(items,self.golden)):
            cfg,ident,wire,binary,limit=item;self.assertEqual(digest(item),row[0])
            if owner is None or i%23==0 or (cfg,ident,limit)!=(owner['cfg'],owner['id'],owner['limit']):
                owner=self.new(cfg,i%3,ident,limit)
            expected={'status':row[1]}
            if row[1]==0:expected['value']=row[2]
            with self.subTest(case=i):self.step(owner,wire,binary,expected)

    def test_native_state_and_sequence_ordered_transcripts(self):
        for cfg in CONFIGS:
            for policy in (0,1,2):
                owner=self.new(cfg,policy)
                events=[(9,1),(0,2),(2,3),(1,4),(0,5),(1,6),(2,3),(2,4),(2,7),
                        (3,None),(4,8),(6,9),(7,10),(8,11),(9,12),(5,13),(2,14),(0,None)]
                for event,sequence in events:
                    wire,binary,kind,seq=packet(cfg[0],event,sequence,True)
                    self.step(owner,wire,binary,{'status':0,'value':{'kind':kind,'sequence':seq}},full=False)
                self.step(owner,b'{',0,{'status':E+8})
                self.step(owner,b'{"event":"media","media":{"payload":"AA"}}',0,{'status':E+9} if cfg[0]!=3 else
                          {'status':0,'value':{'kind':9,'sequence':None}},full=False)

    def test_randomized_native_sessions(self):
        rng=random.Random(59741)
        for cfg in CONFIGS:
            for policy in (0,1,2):
                owner=self.new(cfg,policy)
                for i in range(240):
                    if i and i%41==0:owner=self.new(cfg,policy)
                    event=rng.randrange(10);sequence=rng.choice([None,1,2,3,10,2**64-1,i+1])
                    wire,binary,kind,seq=packet(cfg[0],event,sequence,bool(i%2))
                    self.step(owner,wire,binary,{'status':0,'value':{'kind':kind,'sequence':seq}},full=False)


    def test_frozen_configuration_and_resource_failures(self):
        owner=self.new(CONFIGS[0],2)
        identity=owner['identity'];state=owner['state'];wire=Buffer(b'{"event":"connected"}')
        work,fields,parsed,out=Buffer(64,fill=0xa6),Buffer(256,fill=0xb7),Buffer(256,fill=0xc8),Buffer(256,fill=0xdd)
        args=[state.ptr,state.size,identity.ptr,identity.size,wire.ptr,wire.size,0,
              work.ptr,work.size,fields.ptr,fields.size,parsed.ptr,parsed.size,out.ptr,out.size]
        def attempt(a,wanted):
            before=state.bytes();old=out.bytes()
            self.assertEqual(self.lib.pc_telephony_receive_accept(*a),wanted)
            self.assertEqual(state.bytes(),before);self.assertEqual(out.bytes(),old)
            self.check_state(owner)
        for index,n,wanted in [(8,31,P+3),(10,255,P+3),(12,255,P+11),(14,255,O+2),(14,0,O+2)]:
            a=args.copy();a[index]=n;attempt(a,wanted)
        wrong=Buffer(b'stream2');a=args.copy();a[2:4]=[wrong.ptr,wrong.size];attempt(a,O+3)
        wrong2=Buffer(b'Stream');a=args.copy();a[2:4]=[wrong2.ptr,wrong2.size];attempt(a,O+3)
        malformed=Buffer(b'{');a=args.copy();a[4:6]=[malformed.ptr,malformed.size];a[14]=0;attempt(a,P+8)
        a=args.copy();a[6]=2;attempt(a,P+1)
        for b in (work,fields,parsed,out,wrong,wrong2,wire,malformed):b.assert_canaries()
        self.step(owner,wire.bytes(),0,{'status':0,'value':{'kind':0,'sequence':None}},full=False)
        limited=self.new(CONFIGS[0],2,limit=5)
        self.step(limited,b'{"event":"connected"}',0,{'status':E+2})
        vonage=self.new((3,16000,2),2,ident=b'\xffignored')
        self.step(vonage,b'{"event":"websocket:connected"}',0,
                  {'status':0,'value':{'kind':0,'sequence':None}},full=False)
        self.step(vonage,b'\0\0',1,{'status':0,'value':{'kind':2,'sequence':None}},full=False)

    def test_initialization_bounds_replacement_and_snapshot(self):
        self.assertEqual(self.lib.pc_telephony_receive_state_bytes(0,0),0)
        self.assertEqual(self.lib.pc_telephony_receive_state_bytes(0,MAX-96),MAX)
        self.assertEqual(self.lib.pc_telephony_receive_state_bytes(0,MAX-95),0)
        self.assertEqual(self.lib.pc_telephony_receive_state_bytes(5,1),0)
        self.assertEqual(self.lib.pc_telephony_receive_state_bytes(3,2**64-1),96)
        state,ident=Buffer(120,fill=0xcc),Buffer(b'stream')
        cases=[(0,2,8000,0,95,O+2),(0,3,8000,0,120,S+2),(5,2,8000,0,120,P+1),
               (0,2,8001,0,120,P+1),(4,2,8000,0,120,P+1)]
        for p,policy,rate,enc,size,wanted in cases:
            before=state.bytes()
            result=self.lib.pc_telephony_receive_init(state.ptr,size,p,policy,ident.ptr,ident.size,rate,enc,MAX)
            self.assertEqual(result,wanted);self.assertEqual(state.bytes(),before)
        for source,wanted in [(b'',P+1),(b'\xff',P+8)]:
            b=Buffer(source);before=state.bytes()
            self.assertEqual(self.lib.pc_telephony_receive_init(state.ptr,state.size,0,2,b.ptr,b.size,8000,0,MAX),wanted)
            self.assertEqual(state.bytes(),before);b.assert_canaries()
        self.assertEqual(self.lib.pc_telephony_receive_init(state.ptr,state.size,0,2,ident.ptr,ident.size,8000,0,12),0)
        saved=state.bytes();out=Buffer(80,fill=0xdd)
        for n in (0,40,71):
            self.assertEqual(self.lib.pc_telephony_receive_snapshot(state.ptr,state.size,out.ptr,n),O+2)
            self.assertEqual(out.bytes(),b'\xdd'*80);self.assertEqual(state.bytes(),saved)
        self.assertEqual(self.lib.pc_telephony_receive_init(state.ptr,state.size,3,1,ident.ptr,ident.size,48000,2,0),0)
        self.assertEqual(self.lib.pc_telephony_receive_snapshot(state.ptr,state.size,out.ptr,out.size),0)
        self.assertEqual(struct.unpack('<9Q',out.bytes()[:72]),(3,1,0,0,0,48000,2,0,0))
        big=Buffer(b'x'*(MAX-96));large=Buffer(MAX,fill=0xcc)
        self.assertEqual(self.lib.pc_telephony_receive_init(large.ptr,large.size,0,2,big.ptr,big.size,8000,0,MAX),0)
        self.assertEqual(large.bytes()[96:],big.bytes())
        over=Buffer(b'x'*(MAX-95));before=large.bytes()
        self.assertEqual(self.lib.pc_telephony_receive_init(large.ptr,large.size,0,2,over.ptr,over.size,8000,0,MAX),O+2)
        self.assertEqual(large.bytes(),before)
        for b in (state,ident,out,big,large,over):b.assert_canaries()

    def test_private_state_validation_and_foreign_guards(self):
        owner=self.new(CONFIGS[0]);s=owner['state'];identity=owner['identity']
        wire,work,fields,parsed,out=Buffer(b'{"event":"connected"}'),Buffer(64),Buffer(256),Buffer(256),Buffer(256,fill=0xdd)
        args=[s.ptr,s.size,identity.ptr,identity.size,wire.ptr,wire.size,0,
              work.ptr,work.size,fields.ptr,fields.size,parsed.ptr,parsed.size,out.ptr,out.size]
        for offset,value in [(0,0),(48,0),(56,0),(64,2),(80,2**64-1),(88,1)]:
            raw=bytearray(s.bytes());struct.pack_into('<Q',raw,offset,value);bad=Buffer(bytes(raw))
            a=args.copy();a[0:2]=[bad.ptr,bad.size]
            self.assertEqual(self.lib.pc_telephony_receive_accept(*a),O+1)
            self.assertEqual(bad.bytes(),bytes(raw));bad.assert_canaries()
        for n in (0,47,95):
            a=args.copy();a[1]=n
            self.assertEqual(self.lib.pc_telephony_receive_accept(*a),O+1)
        for index in (1,3,5,8,10,12,14):
            a=args.copy();a[index]=MAX+1
            self.assertEqual(self.lib.pc_telephony_receive_accept(*a),1<<32)
        for index in (0,2,4,7,9,11,13):
            a=args.copy();a[index]=0
            self.assertEqual(self.lib.pc_telephony_receive_accept(*a),2<<32)
            a=args.copy();a[index]=(1<<64)-4
            self.assertEqual(self.lib.pc_telephony_receive_accept(*a),3<<32)
        for first,second in [(0,13),(7,9),(9,11),(11,13),(2,13),(4,7)]:
            a=args.copy();a[first]=a[second]
            self.assertEqual(self.lib.pc_telephony_receive_accept(*a),4<<32)
        self.assertEqual(out.bytes(),b'\xdd'*out.size)
        self.check_state(owner)
        for b in (s,identity,wire,work,fields,parsed,out):b.assert_canaries()

    @classmethod
    def tearDownClass(cls):
        if os.environ.get('PIPECAT_TELEPHONY_RECEIVE_REPORT'):
            Path(os.environ['PIPECAT_TELEPHONY_RECEIVE_REPORT']).write_text(json.dumps({
                'schema':'pipecat.hia.telephony-receive-execution.v1','native_steps':cls.native_steps,
                'actual_original_accept_calls':cls.original.calls if cls.original else 0,
                'mandatory_original_parse_cases':len(cls.golden)},indent=2)+'\n')

if __name__=='__main__':unittest.main()
