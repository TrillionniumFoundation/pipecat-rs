"""Libc fault observations around actual native Frame conversion and retirement."""
from __future__ import annotations
import ctypes as C,hashlib,json
from native import Buffer
from tts_alignment_frames_cases import event
from tts_alignment_frames_native_support import *

def probe():
    d=FramesDriver();observer=C.CDLL(None)
    calibration=observer.word_completion_probe_dirty_free;calibration.restype=C.c_uint64
    assert calibration()==1,'dirty-free positive control failed'
    call=observer.word_completion_fault_call
    call.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.POINTER(C.c_uint64)];call.restype=C.c_uint64
    observations=[]
    def flat(*buffers):return [n for b in buffers for n in (b.ptr.value,b.size)]
    def invoke(library,name,args,buffers,fail,expected,requests,unchanged):
        before=[b.bytes() for b in buffers];argv=(C.c_uint64*12)(*(args+[0]*(12-len(args))));stats=(C.c_uint64*6)()
        result=call(C.cast(getattr(library,name),C.c_void_p),argv,fail,stats)
        assert result==expected,(name,fail,hex(result),hex(expected))
        assert stats[0]==requests and stats[1]==stats[2] and stats[3]==0 and stats[4]==0 and stats[5]<=5,(name,list(stats))
        for i,b in enumerate(buffers):
            b.assert_canaries()
            if i in unchanged:assert b.bytes()==before[i],(name,fail,i)
        observations.append(dict(name=name,fail=fail,status=result,requests=stats[0],allocated=stats[1],freed=stats[2],live=stats[3],dirty=stats[4],peak=stats[5]))
        return [b.bytes() for b in buffers]
    def setup(label):
        identity=d.identity();owner=d.issue(identity)
        status,mapper=d.new(identity,(owner,7,0),max_anchors=1 if label=='anchors' else 256,capacity=136 if label=='smallstate' else 16384);assert status==0
        def e(kind,serial=0,**kw):return event(kind,context=(owner,7,0),segment=(owner,7,serial),**kw)
        events=[e('promoted'),e('word'),e('progress'),e('unmatched'),e('skipped',1)]
        expected=0
        if label=='empty':events=[]
        if label=='duplicate':events=[e('promoted'),e('promoted')];expected=ERRORS['UNKNOWN_SEGMENT']
        if label=='anchors':events=[e('promoted'),e('promoted',1)];expected=ERRORS['FRAME_ANCHORS']
        if label=='context':events=[e('promoted'),dict(e('unmatched'),context=(owner,8,0))];expected=ERRORS['UNKNOWN_CONTEXT']
        if label=='segment':events=[e('promoted'),e('word',1)];expected=ERRORS['UNKNOWN_SEGMENT']
        if label=='retirement':
            assert d.convert(mapper,identity,[e('promoted'),e('word')])[0]==0
            events=[e('word',complete=True),e('progress'),e('promoted',1),e('unreported',1,evidence='Resynchronized',complete=True),e('progress',1,evidence='Resynchronized')]
        if label in ('smallstate','smallrows','smallpool'):expected=ERRORS['SMALL']
        rows,pool=encode_events(events)
        if label=='profile':
            rows=bytearray(rows);put(rows,32,MAX_EXTENT);pool=pool+b'\xff'*(MAX_EXTENT-len(pool));expected=ERRORS['PROFILE']
        return [mapper,identity,Buffer(rows),Buffer(pool),Buffer(0 if label=='smallrows' else 4096,fill=0x91),Buffer(0 if label=='smallpool' else 8192,fill=0x92)],expected
    for label in ('empty','alltypes','duplicate','anchors','context','segment','retirement','smallstate','smallrows','smallpool','profile'):
        buffers,expected=setup(label)
        initial=[b.bytes() for b in buffers]
        baseline=None
        for fail in range(6):
            buffers=[Buffer(raw) for raw in initial]
            unchanged={2,3}
            if fail or expected in (ERRORS['SMALL'],ERRORS['PROFILE']):unchanged=set(range(6))
            elif expected:unchanged|={4,5}
            actual=invoke(d.lib,'pc_tts_alignment_frames_convert',flat(*buffers),buffers,fail,ERRORS['ALLOC'] if fail else expected,fail or 5,unchanged)
            if not fail:baseline=actual
        # A second successful native call with instrumentation has the same exact
        # owned bytes as the first; no hosted state transition is a reference.
        buffers=[Buffer(raw) for raw in initial]
        actual=invoke(d.lib,'pc_tts_alignment_frames_convert',flat(*buffers),buffers,0,expected,5,{2,3})
        assert actual==baseline,(label,'nondeterministic instrumented bytes')
    for label in ('badinput','badstate','validate','retire','clear','new','invalidlimits','smallnew','identityinit','identityvalidate','issue','issuesmall'):
        identity=d.identity();owner=d.issue(identity);status,mapper=d.new(identity,(owner,7,0));assert status==0
        text=Buffer(b'ctx');output=Buffer(8,fill=0xa9);library=d.lib;expected=0
        buffers=[mapper,identity,text,output];unchanged=set(range(4))
        if label in ('badinput','badstate'):
            rows,pool=encode_events([])
            if label=='badinput':rows=b'\xff'*len(rows);expected=ERRORS['BAD_INPUT']
            else:mapper=Buffer(b'\xff'*mapper.size);buffers[0]=mapper;expected=ERRORS['BAD_STATE']
            buffers=[mapper,identity,Buffer(rows),Buffer(pool),Buffer(64),Buffer(0)];unchanged=set(range(6))
            name='pc_tts_alignment_frames_convert';args=flat(*buffers)
        elif label in ('validate','retire','clear'):
            name='pc_tts_alignment_frames_'+label;args=flat(mapper,identity) if label=='validate' else flat(mapper)
            if label!='validate':unchanged.remove(0)
        elif label in ('new','invalidlimits','smallnew'):
            name='pc_tts_alignment_frames_new'
            if label=='smallnew':mapper=Buffer(0);buffers[0]=mapper;expected=ERRORS['SMALL']
            if label=='invalidlimits':expected=ERRORS['INVALID_LIMITS']
            args=flat(identity)+[owner,7,0,1,0 if label=='invalidlimits' else 256]+flat(text,mapper)
            if not expected:unchanged.remove(0)
        else:
            library=d.identities
            if label=='identityinit':identity=Buffer(80,fill=0xa9);buffers[1]=identity;name='pc_tts_frame_identity_init';args=flat(identity);unchanged.remove(1)
            elif label=='identityvalidate':name='pc_tts_frame_identity_validate';args=flat(identity)
            else:
                name='pc_tts_frame_identity_issue_context'
                if label=='issuesmall':output=Buffer(7,fill=0xa9);buffers[3]=output;expected=ERRORS['SMALL']
                else:unchanged-={1,3}
                args=flat(identity,output)
        invoke(library,name,args,buffers,1,expected,0,unchanged)
    print(json.dumps(dict(status='PASS',calls=len(observations),faults=sum(r['fail']!=0 and r['requests']!=0 for r in observations),
        noallocation_calls=sum(r['requests']==0 for r in observations),dirty_frees=sum(r['dirty'] for r in observations),
        observations_sha256=hashlib.sha256(json.dumps(observations,sort_keys=True).encode()).hexdigest())),flush=True)

if __name__=='__main__':probe()
