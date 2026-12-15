"""Byte-only ctypes transport for native WordCompletionTracker qualification."""
from __future__ import annotations
import ctypes as C,struct
from native import Buffer,load_module
from text_segment_map_cases import packet as map_packet

TRACKER_BYTES=135424
MAP_BYTES=528672
WORK_BYTES=622848
OUTPUT_BYTES=332032
SMALL,ARGUMENT,STATE,STALE,ALLOC=0x80000002,0x80000004,0x80000018,0x80000019,0x8000001a
ERRORS={0x80000010:'InvalidLimits',0x80000011:'LimitExceeded("text bytes")',
        0x80000012:'LimitExceeded("tokens")',0x80000013:'LimitExceeded("segments")',
        0x80000014:'LimitExceeded("word bytes")',0x80000015:'LimitExceeded("diff work")',
        0x80000016:'InvalidSegments',0x80000017:'UnalignedLlmText',STALE:'StaleGeneration'}
EVIDENCE=['ProviderReport','Resynchronized','UnreportedRemainder','AlreadyComplete']
def packet(case):
    request=dict(tts=case['tts'],original=case.get('display') or '',llm=case.get('llm'))
    for name in ('segments','limits'):
        if name in case:request[name]=case[name]
    return map_packet(request)
def assert_buffers(*buffers):
    for b in buffers:b.assert_canaries()
def error(status):
    if status not in ERRORS:raise AssertionError('unexpected native refusal '+hex(status))
    return dict(ok=False,error=ERRORS[status])
def parse_map(raw):
    h=struct.unpack_from('<16Q',raw);pos=128;texts=[]
    for n in h[12:15]:texts.append(raw[pos:pos+n].decode());pos+=n
    rows=[]
    for _ in range(h[11]):
        r=struct.unpack_from('<7Q',raw,pos);pos+=56
        a=raw[pos:pos+r[5]].decode();pos+=r[5]
        b=raw[pos:pos+r[6]].decode();pos+=r[6]
        rows.append(dict(original=a,tts=b,start=r[0],end=r[1],transformed=bool(r[2]),tts_alnums=r[3],original_alnums=r[4]))
    overflow=raw[pos:pos+h[6]].decode() if h[5] else None;pos+=h[6]
    assert pos==len(raw) and h[15]==1
    return dict(tts=texts[0],original=texts[1],llm=texts[2],raw_pos=h[0],user_pos=h[1],llm_pos=h[2],reported_pos=h[3],
        last_completed=None if h[4]==2**64-1 else h[4],overflow=overflow,leading_duplicate=h[7],
        resynchronized=bool(h[8]),transformed=bool(h[9]),complete=bool(h[10]),segments=rows)
def parse_tracker(raw):
    h=struct.unpack_from('<32Q',raw);assert h[0]==0x31534357 and h[1]==len(raw) and h[31]==1
    pos=256;strings=[]
    for flag,n in ((h[6],h[7]),(h[8],h[9]),(h[10],h[11])):
        strings.append(raw[pos:pos+n].decode() if flag else None);pos+=n
    last=None
    if h[5]:
        last=dict(generation=h[2],word=strings[0],overflow=strings[1],source_text=strings[2],
            source_span=[h[12],h[13]] if h[10] else None,display_pos=h[14],raw_pos=h[15],
            complete=bool(h[16]),suppress_in_context=bool(h[17]),evidence=EVIDENCE[h[18]])
    views=[]
    for i,n in enumerate(h[20:26]):
        views.append(raw[pos:pos+n].decode() if i<4 or h[19] else None);pos+=n
    assert pos==len(raw)
    return dict(generation=h[2],complete=bool(h[3]),has_unreported_text=bool(h[4]),last=last,
        accumulated_user=views[0],remaining_user=views[1],accumulated_tts=views[2],remaining_tts=views[3],
        accumulated_llm=views[4],remaining_llm=views[5])

class Driver:
    def __init__(self):
        self.lib=load_module('text/word_completion');self.maps=load_module('text/segment_map')
        self.events=self.snapshots=self.constructions=0
    def create(self,case,*,tracker_capacity=TRACKER_BYTES,map_capacity=MAP_BYTES):
        t=Buffer(tracker_capacity,fill=0xa5);m=Buffer(map_capacity,fill=0x6d);p=Buffer(packet(case))
        before_t,before_m=t.bytes(),m.bytes();count=0;self.constructions+=1
        if case.get('constructor')=='from_map':
            w=Buffer(WORK_BYTES,fill=0x9b)
            result=self.maps.pc_text_segment_map_create(p.ptr,p.size,m.ptr,m.size,w.ptr,w.size)
            assert_buffers(w)
            if result==0:
                for word in case.get('map_events',[]):
                    count+=1;q=Buffer(word.encode());before=m.bytes()
                    result=self.maps.pc_text_segment_map_advance(m.ptr,m.size,q.ptr,q.size,w.ptr,w.size)
                    assert_buffers(q,m,w)
                    if result:
                        assert m.bytes()==before
                        break
            if result==0:
                saved=m.bytes()
                result=self.lib.pc_word_completion_from_map(m.ptr,m.size,case['generation'],
                    int(case.get('has_llm',case.get('llm') is not None)),t.ptr,t.size)
                assert m.bytes()==saved
        else:
            result=self.lib.pc_word_completion_new(p.ptr,p.size,case['generation'],
                int(case.get('display') is not None),t.ptr,t.size,m.ptr,m.size)
            if result:assert m.bytes()==before_m
        assert p.bytes()==packet(case)
        if result:assert t.bytes()==before_t
        if result==0:
            used=struct.unpack_from('<Q',m.bytes(),8)[0]
            assert m.bytes()[used:]==before_m[used:]
            assert t.bytes()[TRACKER_BYTES:]==before_t[TRACKER_BYTES:]
        assert_buffers(t,m,p)
        return result,t,m,count
    def snapshot(self,t,m):
        out=Buffer(OUTPUT_BYTES+19,fill=0xcd);before=(t.bytes(),m.bytes())
        n=self.lib.pc_word_completion_snapshot(t.ptr,t.size,m.ptr,m.size,out.ptr,out.size)
        assert n<0x80000000,hex(n)
        assert out.bytes()[n:]==bytes([0xcd])*(out.size-n)
        value=parse_tracker(out.bytes()[:n]);assert_buffers(out,t,m)
        out=Buffer(561280+19,fill=0xcd)
        n=self.maps.pc_text_segment_map_snapshot(m.ptr,m.size,out.ptr,out.size)
        assert n<0x80000000,hex(n)
        assert out.bytes()[n:]==bytes([0xcd])*(out.size-n)
        value['map']=parse_map(out.bytes()[:n]);assert_buffers(out,t,m)
        assert before==(t.bytes(),m.bytes());self.snapshots+=1
        return value
    def event(self,t,m,event,capacity=OUTPUT_BYTES+19):
        op=event['op'];raw=(event.get('word') if op in ('add','belongs') else event.get('overflow')) or b''
        q=Buffer(raw.encode() if isinstance(raw,str) else raw)
        o=Buffer(capacity,fill=0x7b);before=(t.bytes(),m.bytes());qp=q.bytes()
        if op=='add':n=self.lib.pc_word_completion_add(t.ptr,t.size,m.ptr,m.size,event['generation'],q.ptr,q.size,o.ptr,o.size)
        elif op=='complete':n=self.lib.pc_word_completion_complete(t.ptr,t.size,m.ptr,m.size,event['generation'],int(event.get('overflow') is not None),q.ptr,q.size,o.ptr,o.size)
        elif op=='reset':n=self.lib.pc_word_completion_reset(t.ptr,t.size,m.ptr,m.size,event['generation'])
        else:n=self.lib.pc_word_completion_belongs(t.ptr,t.size,m.ptr,m.size,q.ptr,q.size)
        assert_buffers(t,m,q,o);assert q.bytes()==qp;self.events+=1
        if n>=0x80000000 or op=='belongs':assert before==(t.bytes(),m.bytes())
        if n>=0x80000000 or op in ('reset','belongs'):assert o.bytes()==bytes([0x7b])*o.size
        if n>=0x80000000:return n,None,o
        if op in ('add','complete'):
            assert o.bytes()[n:]==bytes([0x7b])*(o.size-n)
            return n,dict(ok=True,completion=parse_tracker(o.bytes()[:n])['last']),o
        return n,dict(ok=True,**({'belongs':bool(n)} if op=='belongs' else {})),o
    def observe(self,case):
        status,t,m,count=self.create(case)
        if status:return dict(**error(status),map_events=count)
        initial=self.snapshot(t,m);events=[]
        for event in case['events']:
            status,result,_=self.event(t,m,event)
            if status>=0x80000000:result=error(status)
            events.append(dict(result=result,snapshot=self.snapshot(t,m)))
        return dict(ok=True,initial=initial,events=events,final=self.snapshot(t,m),map_events=count)
