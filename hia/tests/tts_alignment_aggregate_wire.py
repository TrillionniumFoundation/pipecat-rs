"""Byte transport only; all alignment, queue, clock and identity work is native."""
from __future__ import annotations
import itertools,struct,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'text'))
import tts_alignment_aggregate_layout as L
import tts_alignment_frames_layout as F
from native import Buffer,load_module

MAX=1048576
FILL=0xa7
ERROR_NAMES={value:key for key,value in L.ORIGINAL_ERRORS.items()}
ERROR_NAMES.update({F.ERRORS['INVALID_LIMITS']:'Alignment(InvalidLimits)',
 F.ERRORS['UNKNOWN_CONTEXT']:'Alignment(UnknownContext)',F.ERRORS['UNKNOWN_SEGMENT']:'Alignment(UnknownSegment)',
 F.ERRORS['FRAME_ANCHORS']:'Alignment(LimitExceeded("frame anchors"))',
 F.ERRORS['IDENTITY_EXHAUSTED']:'Alignment(IdentityExhausted)'})
def u64(raw,at):return struct.unpack_from('<Q',raw,at)[0]
def args(buffers):return list(itertools.chain.from_iterable((b.ptr,b.size) for b in buffers))
def set64(raw,at,value):struct.pack_into('<Q',raw,at,value)

def packet(case,event=None,prefix=b'',suffix=b''):
    raw=bytearray(256)+prefix;known={}
    def put(at,value):set64(raw,at,int(value))
    def text(at,value):
        data=value.encode('utf-8')
        if data not in known:known[data]=len(raw);raw.extend(data)
        put(at,known[data]);put(at+8,len(data))
    put(0,L.REQUEST_MAGIC);put(8,1)
    if event is None:
        put(16,0);put(32,case['generation']);put(40,case['append']);put(48,case['reporting']=='completion')
        put(56,case['max_anchors']);text(64,case['context_id']);put(80,case['language'] is not None)
        if case['language'] is not None:text(88,case['language'])
        for i,value in enumerate(case['limits']):put(104+8*i,value)
    else:
        op=event['op'];put(16,L.OPERATIONS[op])
        if op=='register':
            for at,key in [(32,'synthesis'),(48,'display'),(64,'original'),(80,'aggregated_by')]:text(at,event[key])
            put(96,event['spaces'])
        elif op=='skip':
            text(32,event['display']);text(48,event['original']);put(64,event['destination'] is not None)
            if event['destination'] is not None:text(72,event['destination'])
            text(88,event['aggregated_by']);put(104,event['spaces'])
        elif op=='word':text(32,event['text']);put(48,event['seconds_bits']);put(56,event['spaces'])
        elif op in ('start','finish'):put(32,event['now']);put(40,event['previous'])
    raw.extend(suffix);put(24,len(raw));return bytes(raw)

def snapshot(raw):
    assert len(raw)>=192 and (u64(raw,0),u64(raw,8),u64(raw,16))==(L.SNAPSHOT_MAGIC,192,1)
    boundary=dict(ok=True,value=u64(raw,88)) if u64(raw,80) else dict(ok=False,error='TimestampOverflow')
    return dict(context=dict(generation=u64(raw,32),serial=u64(raw,40)),
        baseline=u64(raw,56) if u64(raw,48) else None,last_pts=u64(raw,64),closed=bool(u64(raw,72)),boundary=boundary)

def events(rows,pool,owner):
    assert (u64(rows,0),u64(rows,24),u64(rows,40))==(F.EVENT_MAGIC,F.EVENT_ROW_BYTES,1)
    count,used=u64(rows,16),u64(rows,8);assert used==64+count*384<=len(rows)
    assert u64(rows,32)<=len(pool)
    result=[];evidence=list(F.ALIGNMENT_EVIDENCE);outcomes=list(F.SYNTHESIS_OUTCOME)
    for n in range(count):
        base=64+384*n
        def val(name):return u64(rows,base+F.EVENT_FIELDS[name])
        def text(name):
            b=base+F.EVENT_SPANS[name];start,size=u64(rows,b),u64(rows,b+8)
            assert start+size<=u64(rows,32)
            return pool[start:start+size].decode('utf-8')
        kind=list(F.EVENT_KINDS)[val('kind')]
        assert val('context_owner')==owner
        event=dict(kind=kind,context=dict(generation=val('context_generation'),serial=val('context_serial')))
        if kind!='unmatched':
            assert val('segment_present')==1 and val('segment_owner')==owner
            event['segment']=dict(generation=val('segment_generation'),serial=val('segment_serial'))
        if kind=='promoted':event.update(synthesis=text('synthesis'),display=text('display'),original=text('original'))
        elif kind in ('word','unreported'):
            completion=dict(generation=val('completion_generation'),word=text('synthesis') if val('word_present') else None,
                overflow=text('overflow') if val('overflow_present') else None,
                source_text=text('original') if val('source_present') else None,
                source_span=[val('source_start'),val('source_end')] if val('source_span_present') else None,
                display_pos=val('display_pos'),raw_pos=val('raw_pos'),complete=bool(val('complete')),
                suppress_in_context=bool(val('suppress')),evidence=evidence[val('evidence')])
            event.update(pts_ns=val('inner_pts'),completion=completion,append=bool(val('append')),spaces=bool(val('spaces')))
        elif kind=='progress':
            event.update(pts_ns=val('inner_pts'),text=text('display'),accumulated=text('accumulated'),
                remaining=text('remaining'),evidence=evidence[val('evidence')])
        elif kind=='skipped':
            event.update(text=text('display'),original=text('original'),destination=text('destination') if val('destination_present') else None,
                         pts_ns=val('inner_pts') if val('inner_pts_present') else None)
        else:event.update(word=text('synthesis'),pts_ns=val('inner_pts'))
        result.append(dict(event=event,pts_ns=val('pts_ns'),outcome=outcomes[val('outcome')],
            aggregated_by=text('aggregated_by'),audio_offset_ns=val('audio_offset_ns') if val('audio_present') else None,
            spaces=bool(val('timed_spaces'))))
    return result

class Driver:
    def __init__(self,library=None):
        self.lib=library or load_module('text/tts_alignment_aggregate');self.calls=0
    def invoke(self,name,buffers):
        self.calls+=1;rc=getattr(self.lib,name)(*args(buffers))
        for b in buffers:b.assert_canaries()
        return rc
    def identity(self):
        owner=Buffer(80,fill=FILL)
        assert self.invoke('pc_tts_frame_identity_init',[owner])==0
        return owner
    def create(self,case,identity=None,capacities=(MAX,MAX,MAX),prefix=b'',suffix=b''):
        ident=identity or self.identity();r=Buffer(packet(case,prefix=prefix,suffix=suffix))
        s,b,m=[Buffer(capacity,fill=FILL) for capacity in capacities]
        before=r.bytes();rc=self.invoke('pc_tts_alignment_aggregate_new',[r,ident,s,b,m])
        assert r.bytes()==before
        return rc,[s,b,m,ident]
    def snapshot(self,state):
        out=Buffer(211,fill=FILL);before=[b.bytes() for b in state]
        rc=self.invoke('pc_tts_alignment_aggregate_snapshot',state+[out]);assert rc==192,hex(rc)
        assert [b.bytes() for b in state]==before and out.bytes()[192:]==bytes([FILL])*19
        return snapshot(out.bytes())
    def step(self,state,case,event,capacities=(MAX,MAX,MAX),prefix=b'',suffix=b''):
        from tts_alignment_frames_wire import decode_frames
        r=Buffer(packet(case,event,prefix=prefix,suffix=suffix));outs=[Buffer(n,fill=FILL) for n in capacities]
        before=r.bytes();rc=self.invoke('pc_tts_alignment_aggregate_step',state+[r]+outs)
        assert r.bytes()==before
        if rc:
            assert all(b.bytes()==bytes([FILL])*b.size for b in outs)
            return rc,None,outs
        er,fr,pr=[b.bytes() for b in outs];en,fn,pn=u64(er,8),u64(fr,8),u64(fr,32)
        assert er[en:]==bytes([FILL])*(len(er)-en)
        assert fr[fn:]==bytes([FILL])*(len(fr)-fn)
        assert pr[pn:]==bytes([FILL])*(len(pr)-pn)
        result=dict(events=events(er[:en],pr[:pn],u64(state[0].bytes(),L.STATE_FIELDS['OWNER'])),
                    frames=decode_frames(fr[:fn],pr[:pn]))
        return rc,result,outs
