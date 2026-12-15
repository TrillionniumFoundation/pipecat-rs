"""Mechanical byte carriers for actual native sequencer calls, without routing logic."""
from __future__ import annotations
import ctypes as C,struct,sys
from pathlib import Path
from native import Buffer,HIA_ROOT,load_module
sys.path.insert(0,str(HIA_ROOT/'text'))
import aggregated_sequencer_layout as L
MAX=L.MAX_EXTENT
FILL=0xa5
ERROR_NAMES={v:k for k,v in L.ORIGINAL_ERRORS.items()}
def u64(raw,offset):return struct.unpack_from('<Q',raw,offset)[0]
def put(raw,offset,value):struct.pack_into('<Q',raw,offset,value)
def arguments(*buffers):return [x for b in buffers for x in (b.ptr,b.size)]

def packet(spec,event=None,context=None,*,prefix=b'',suffix=b''):
    raw=bytearray(L.REQUEST_BYTES);raw.extend(prefix)
    put(raw,0,L.REQUEST_MAGIC);put(raw,16,1)
    if event is None:
        put(raw,32,spec['generation'])
        for i,value in enumerate(spec['limits']):put(raw,64+i*8,value)
    else:
        name=event['op'];put(raw,24,L.OPERATIONS[name])
        if name=='open':put(raw,64,int(event['append']))
        if name in ('spoken','skipped','word','close'):
            assert context is not None
            for at,value in zip((32,40,48),context,strict=True):put(raw,at,value)
        if name in ('word','close'):put(raw,56,event['pts'])
        if name in ('spoken','word'):put(raw,64,int(event['spaces']))
        strings=[]
        if name=='spoken':strings=[(80,event['tts']),(96,event['display']),(112,event['llm'])]
        if name=='skipped':
            strings=[(80,event['text']),(96,event['raw_text'])]
            if event['destination'] is not None:put(raw,72,1);strings.append((112,event['destination']))
        if name=='word':strings=[(80,event['word'])]
        for at,text in strings:
            encoded=text.encode();put(raw,at,len(raw));put(raw,at+8,len(encoded));raw.extend(encoded)
    raw.extend(suffix);put(raw,8,len(raw));return bytes(raw)

def decode_events(rows,pool,owners):
    assert len(rows)>=L.EVENT_HEADER and u64(rows,0)==L.EVENT_MAGIC
    used,count,width,pn,version=u64(rows,8),u64(rows,16),u64(rows,24),u64(rows,32),u64(rows,40)
    assert width==L.EVENT_ROW and used==L.EVENT_HEADER+count*width and used<=len(rows)
    assert pn<=len(pool) and version==1 and rows[48:64]==bytes(16)
    out=[]
    for at in range(L.EVENT_HEADER,used,width):
        row=rows[at:at+width]
        def get(field):return u64(row,L.EVENT_FIELDS[field])
        def boolean(field):
            value=get(field);assert value in (0,1);return bool(value)
        def text(field):
            begin=get(field);size=u64(row,L.EVENT_FIELDS[field]+8)
            assert begin<=pn and size<=pn-begin
            return pool[begin:begin+size].decode()
        def identity(prefix):
            native=get(prefix+'_OWNER');assert native in owners
            return dict(owner=owners[native],generation=get(prefix+'_GENERATION'),serial=get(prefix+'_SERIAL'))
        kind=get('KIND');assert kind in (0,1,2,3)
        assert row[264:288]==bytes(24)
        context=identity('CTX');pts=get('PTS') if boolean('PTS_PRESENT') else None
        if kind in (0,1):
            assert boolean('SEG_PRESENT') and pts is not None
            span=[get('SPAN_START'),get('SPAN_END')] if boolean('SPAN_PRESENT') else None
            evidence=get('EVIDENCE');assert 0<=evidence<4
            completion=dict(generation=get('GENERATION'),word=text('WORD') if boolean('WORD_PRESENT') else None,
                overflow=text('OVERFLOW') if boolean('OVERFLOW_PRESENT') else None,
                source_text=text('SOURCE') if boolean('SOURCE_PRESENT') else None,source_span=span,
                display_pos=get('DISPLAY_POS'),raw_pos=get('RAW_POS'),complete=boolean('COMPLETE'),
                suppress_in_context=boolean('SUPPRESS'),evidence=['ProviderReport','Resynchronized','UnreportedRemainder','AlreadyComplete'][evidence])
            result=dict(kind='word' if kind==0 else 'unreported',context=context,segment=identity('SEG'),pts=pts,
                completion=completion,append=boolean('APPEND'),spaces=boolean('SPACES'))
        elif kind==2:
            assert boolean('SEG_PRESENT') and boolean('WORD_PRESENT') and boolean('SOURCE_PRESENT')
            result=dict(kind='skipped',context=context,segment=identity('SEG'),pts=pts,text=text('WORD'),
                raw_text=text('SOURCE'),destination=text('DEST') if boolean('DEST_PRESENT') else None)
        else:
            assert not boolean('SEG_PRESENT') and boolean('WORD_PRESENT') and pts is not None
            result=dict(kind='unmatched',context=context,pts=pts,word=text('WORD'))
        out.append(result)
    return out

class Driver:
    def __init__(self):
        self.lib=load_module('text/aggregated_sequencer');self.calls=0;self.owners={};self.handles={}
    def invoke(self,name,*values):
        self.calls+=1;return getattr(self.lib,name)(*values)
    def identity(self):
        value=Buffer(80,fill=FILL)
        assert self.invoke('pc_tts_frame_identity_init',*arguments(value))==0
        return value
    def create(self,spec,identity,index=0,capacities=None):
        capacities=[MAX,MAX] if capacities is None else capacities
        state=[Buffer(n,fill=FILL) for n in capacities];request=Buffer(packet(spec))
        before=identity.bytes()
        rc=self.invoke('pc_aggregated_sequencer_new',*arguments(request,identity,*state))
        if rc:
            assert identity.bytes()==before
            assert all(b.bytes()==bytes([FILL])*b.size for b in state)
        else:
            owner=u64(state[0].bytes(),L.STATE_FIELDS['OWNER']);assert owner not in self.owners
            self.owners[owner]=index
            for b in state:assert b.bytes()[u64(b.bytes(),8):]==bytes([FILL])*(b.size-u64(b.bytes(),8))
        request.assert_canaries()
        for b in [identity]+state:b.assert_canaries()
        return rc,state
    def snapshot(self,state,identity):
        out=Buffer(L.SNAPSHOT_BYTES+17,fill=FILL)
        rc=self.invoke('pc_aggregated_sequencer_snapshot',*arguments(*state,identity,out))
        assert rc==0,hex(rc)
        raw=out.bytes();assert u64(raw,0)==L.SNAPSHOT_MAGIC and u64(raw,8)==128 and u64(raw,16)==1
        assert raw[96:128]==bytes(32) and raw[128:]==bytes([FILL])*17
        out.assert_canaries()
        return dict(generation=u64(raw,32),live_contexts=u64(raw,56),pending_slots=u64(raw,64),pending_text_bytes=u64(raw,72))
    def step(self,state,identity,event,*,capacities=None,prefix=b'',suffix=b''):
        context=self.handles.get(event.get('context'))
        request=Buffer(packet(None,event,context,prefix=prefix,suffix=suffix))
        capacities=[MAX,MAX,L.RESULT_BYTES] if capacities is None else capacities
        out=[Buffer(n,fill=FILL) for n in capacities]
        rc=self.invoke('pc_aggregated_sequencer_step',*arguments(*state,identity,request,*out))
        if rc:
            assert all(b.bytes()==bytes([FILL])*b.size for b in out)
            result=dict(ok=False,error=ERROR_NAMES.get(rc,hex(rc)))
        else:
            rows,pool,meta=[b.bytes() for b in out]
            assert u64(meta,0)==L.RESULT_MAGIC and u64(meta,8)==L.RESULT_BYTES and u64(meta,16)==1
            name=event['op'];assert u64(meta,24)==L.OPERATIONS[name]
            result=dict(ok=True)
            if name in ('open','spoken','skipped'):
                native=(u64(meta,32),u64(meta,40),u64(meta,48));assert native[0] in self.owners
                result['id']=dict(owner=self.owners[native[0]],generation=native[1],serial=native[2])
                if name=='open':self.handles[event['handle']]=native
            if name in ('word','skipped','close'):result['events']=decode_events(rows,pool,self.owners)
            else:assert decode_events(rows,pool,self.owners)==[]
            if name=='interrupt':result['value']=u64(meta,56)
            assert rows[u64(rows,8):]==bytes([FILL])*(len(rows)-u64(rows,8))
            assert pool[u64(rows,32):]==bytes([FILL])*(len(pool)-u64(rows,32))
            assert meta[L.RESULT_BYTES:]==bytes([FILL])*(len(meta)-L.RESULT_BYTES)
        for b in state+[identity,request]+out:b.assert_canaries()
        return rc,result,out
