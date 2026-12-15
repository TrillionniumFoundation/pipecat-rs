"""Native frame-mapper calls and byte assertions only, with no hosted mapper."""
from __future__ import annotations
from native import Buffer,load_module
from tts_alignment_frames_wire import *

SEMANTIC={ERRORS['INVALID_LIMITS']:'Alignment(InvalidLimits)',ERRORS['UNKNOWN_CONTEXT']:'Alignment(UnknownContext)',
    ERRORS['UNKNOWN_SEGMENT']:'Alignment(UnknownSegment)',ERRORS['FRAME_ANCHORS']:'Alignment(LimitExceeded("frame anchors"))',
    ERRORS['IDENTITY_EXHAUSTED']:'Alignment(IdentityExhausted)'}

class FramesDriver:
    def __init__(self):
        self.lib=load_module('text/tts_alignment_frames');self.identities=load_module('text/tts_frame_identity')
        self.calls=0;self.events=0;self.frames=0
    def identity(self):
        identity=Buffer(80,fill=0xa9)
        assert self.identities.pc_tts_frame_identity_init(identity.ptr,identity.size)==0
        identity.assert_canaries();return identity
    def issue(self,identity):
        output=Buffer(13,fill=0xa9)
        status=self.identities.pc_tts_frame_identity_issue_context(identity.ptr,identity.size,output.ptr,output.size)
        assert status==0,status
        assert output.bytes()[8:]==b'\xa9'*5
        identity.assert_canaries();output.assert_canaries();return u64(output.bytes(),0)
    def new(self,identity,context,*,name='ctx',append=True,max_anchors=256,capacity=32768):
        mapper=Buffer(capacity,fill=0xb7);text=Buffer(name.encode('utf-8'))
        status=self.lib.pc_tts_alignment_frames_new(identity.ptr,identity.size,*context,int(append),max_anchors,text.ptr,text.size,mapper.ptr,mapper.size)
        for b in (identity,text,mapper):b.assert_canaries()
        if status:assert mapper.bytes()==b'\xb7'*capacity
        else:
            used=u64(mapper.bytes(),8);assert mapper.bytes()[used:]==b'\xb7'*(capacity-used)
            assert self.lib.pc_tts_alignment_frames_validate(mapper.ptr,mapper.size,identity.ptr,identity.size)==0
        return status,mapper
    def convert(self,mapper,identity,events,*,rows_capacity=None,pool_capacity=None):
        rows,pool=encode_events(events)
        if rows_capacity is None:rows_capacity=min(MAX_EXTENT,64+len(events)*320+17)
        if pool_capacity is None:pool_capacity=min(MAX_EXTENT,len(pool)+1024+len(events)*64+17)
        er,ep=Buffer(rows),Buffer(pool);fr,fp=Buffer(rows_capacity,fill=0xa5),Buffer(pool_capacity,fill=0x9b)
        before_mapper,before_identity=mapper.bytes(),identity.bytes()
        status=self.lib.pc_tts_alignment_frames_convert(mapper.ptr,mapper.size,identity.ptr,identity.size,er.ptr,er.size,ep.ptr,ep.size,fr.ptr,fr.size,fp.ptr,fp.size)
        self.calls+=1;self.events+=len(events)
        for b in (mapper,identity,er,ep,fr,fp):b.assert_canaries()
        assert er.bytes()==rows and ep.bytes()==pool
        if status:
            assert fr.bytes()==b'\xa5'*fr.size and fp.bytes()==b'\x9b'*fp.size
            if status not in SEMANTIC:assert mapper.bytes()==before_mapper and identity.bytes()==before_identity
            result=None
        else:
            rowused=u64(fr.bytes(),8);poolused=u64(fr.bytes(),32)
            assert fr.bytes()[rowused:]==b'\xa5'*(fr.size-rowused)
            assert fp.bytes()[poolused:]==b'\x9b'*(fp.size-poolused)
            assert fp.bytes()[:len(pool)]==pool
            result=decode_frames(fr.bytes(),fp.bytes());self.frames+=len(result)
        assert self.lib.pc_tts_alignment_frames_validate(mapper.ptr,mapper.size,identity.ptr,identity.size)==0
        return status,result,(er,ep,fr,fp)

    def direct(self,case,witness):
        """Replay actual original identity witnesses through native-issued owners.

        The original probe constructs three sequencers and observes their public
        Context/Segment generation and serial fields. Its construction order
        gives the opaque owner equivalence classes; native HIA issues the three
        corresponding owners. This tests the mapper, not native registration.
        """
        identity=self.identity();owners=[self.issue(identity) for _ in range(3)]
        contexts=[(owners[o],row['generation'],row['serial']) for o,row in zip((0,0,1,2),witness['contexts'],strict=True)]
        assert [[a==b for b in contexts] for a in contexts]==witness['context_equal']
        segments=[]
        for i,row in enumerate(witness['segments']):
            owner=owners[0 if i<4 or i>=8 else 1 if i<6 else 2]
            segments.append((owner,row['generation'],row['serial']))
        before=(self.calls,self.events,self.frames);mappers=[];result=None;new_count=0
        for index,spec in enumerate(case['mappers']):
            new_count+=1
            status,mapper=self.new(identity,contexts[spec['context']],name=spec['context_id'],append=spec['append'],max_anchors=spec['max_anchors'])
            if status:
                result=dict(ok=False,phase='new',mapper=index,error=SEMANTIC[status]);break
            mappers.append(mapper)
        if result is None:
            batches=[]
            for batch in case['batches']:
                events=[dict(row,context=contexts[row['context']],segment=segments[row['segment']]) for row in batch['events']]
                status,frames,_=self.convert(mappers[batch['mapper']],identity,events)
                batches.append(dict(ok=False,mapper=batch['mapper'],error=SEMANTIC[status]) if status else dict(ok=True,mapper=batch['mapper'],frames=frames))
            result=dict(ok=True,batches=batches)
        result['execution']=dict(mapper_new=new_count,convert_batches=self.calls-before[0],supplied_events=self.events-before[1],
            emitted_frames=self.frames-before[2],allocated_frames=u64(identity.bytes(),32)-1,
            name_allocations={name:u64(identity.bytes(),40+8*i) for i,name in enumerate(FRAME_CLASSES)})
        return result

def aggregate_event(timed,owner):
    """Flatten already-observed Rust fields; do not calculate completions/timing."""
    e=timed['event'];c=e['context'];kind=e['kind']
    row=dict(kind=kind,context=(owner,c['generation'],c['serial']),pts=timed['pts_ns'],outcome=timed['outcome'],
        audio_offset=timed['audio_offset_ns'],timed_spaces=timed['spaces'],aggregated_by=timed['aggregated_by'])
    if 'segment' in e:
        s=e['segment'];row['segment']=(owner,s['generation'],s['serial'])
    if kind=='promoted':row.update(tts=e['synthesis'],display=e['display'],original=e['original'])
    elif kind in ('word','unreported'):
        c=e['completion'];row.update(append=e['append'],spaces=e['spaces'],inner_pts=e['pts_ns'],
            generation=c['generation'],word=c['word'],overflow=c['overflow'],source=c['source_text'],source_span=c['source_span'],
            display_pos=c['display_pos'],raw_pos=c['raw_pos'],complete=c['complete'],suppress=c['suppress_in_context'],evidence=c['evidence'])
    elif kind=='progress':row.update(display=e['text'],accumulated=e['accumulated'],remaining=e['remaining'],evidence=e['evidence'],inner_pts=e['pts_ns'])
    elif kind=='skipped':row.update(display=e['text'],original=e['original'],destination=e['destination'],inner_pts=e['pts_ns'])
    else:row.update(word=e['word'],inner_pts=e['pts_ns'])
    return row
