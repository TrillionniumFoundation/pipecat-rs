"""Direct original Frame-mapper inputs; expected results must come from Rust."""
from __future__ import annotations
import copy,hashlib,itertools,json,random,struct

U64=2**64-1
def wire(value):return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
def input_digest(rows):
    h=hashlib.sha256()
    for label,value in rows:
        for raw in (label.encode(),wire(value)):h.update(struct.pack('<Q',len(raw)));h.update(raw)
    return h.hexdigest()
def event(kind,**changes):
    value=dict(kind=kind,context=0,segment=0,pts=0,outcome='Pending',aggregated_by='sentence',
        audio_offset=None,timed_spaces=False,tts='synthesis',display='display',original='original',
        word='word',overflow=None,source='source',source_span=[0,6],generation=7,
        display_pos=6,raw_pos=4,complete=False,suppress=False,evidence='ProviderReport',
        append=True,spaces=False,inner_pts=0,accumulated='display',remaining='',destination=None)
    value.update(changes)
    if kind=='unmatched' and value['word'] is None:value['word']=''
    return value
def batch(*events,mapper=0):return dict(mapper=mapper,events=list(events))
def cases():
    rows=[]
    def put(label,batches=(),**changes):
        value=dict(mappers=[dict(context=0,context_id='ctx',append=True,max_anchors=256),
                            dict(context=2,context_id='ctx',append=True,max_anchors=256)],batches=list(batches),extra_segments=0)
        value.update(changes);rows.append((label+'/'+str(len(rows)),copy.deepcopy(value)))
    put('empty',[batch()])
    put('all-four-frames',[batch(event('promoted')),batch(event('word'),event('progress')),
        batch(event('unreported',evidence='UnreportedRemainder',complete=True),event('progress',evidence='UnreportedRemainder')),
        batch(event('skipped',segment=1,destination='speaker'),event('unmatched',word='orphan'))])
    for complete,spaces,timed,append,suppress,evidence in itertools.product((False,True),(False,True),(False,True),
            (False,True),(False,True),('ProviderReport','Resynchronized','UnreportedRemainder','AlreadyComplete')):
        put('completion-flags',[batch(event('promoted',timed_spaces=timed)),
            batch(event('word',complete=complete,spaces=spaces,timed_spaces=timed,append=append,suppress=suppress,evidence=evidence),
                  event('progress',evidence=evidence))])
    for outer,first,second,source,word,span in itertools.product((False,True),(False,True),(False,True),
            (None,'',' original '),(None,'','provider'),(None,[0,3],[7,2])):
        mappers=[dict(context=0,context_id='ctx',append=outer,max_anchors=1)]
        put('source-part-boundary',[batch(event('promoted')),
            batch(event('word',append=first,source=source,word=word,source_span=span)),
            batch(event('word',append=second,source=source,word=word,source_span=span)),
            batch(event('word',complete=True),event('progress'))],mappers=mappers)
    for evidence in ('ProviderReport','Resynchronized','UnreportedRemainder','AlreadyComplete'):
        for kind in ('word','unreported','progress'):
            put('unknown-anchor-'+kind,[batch(event(kind,evidence=evidence))])
            put('retired-anchor-'+kind,[batch(event('promoted')),
                batch(event('word',complete=True)),batch(event(kind,evidence=evidence))])
    for context in (1,2,3):
        for kind in ('promoted','word','unreported','progress','skipped','unmatched'):
            put('different-opaque-context',[batch(event(kind,context=context))])
            put('context-check-before-retirement',[batch(event('promoted')),
                batch(event('word',complete=True),event(kind,context=context))])
    for capacity in (0,1,2,256,U64):
        configs=[dict(context=0,context_id='ctx',append=True,max_anchors=capacity),
                 dict(context=2,context_id='ctx',append=True,max_anchors=256)]
        put('anchor-capacity',[batch(event('promoted'),event('promoted',segment=1)),
            batch(event('promoted',context=2,segment=4),mapper=1)],mappers=configs)
        put('duplicate-anchor-counter',[batch(event('promoted'),event('promoted')),
            batch(event('promoted',context=2,segment=4),event('word',context=2,segment=4),mapper=1)],mappers=configs)
    for middle in ('progress','word','skipped','unmatched','promoted'):
        for evidence in ('ProviderReport','Resynchronized'):
            put('retirement-order',[batch(event('promoted')),
                batch(event('word',complete=True),event(middle,evidence=evidence),event('progress'))])
    one=[dict(context=0,context_id='ctx',append=True,max_anchors=1)]
    put('long-batch-live-budget',[batch(*sum(([event('promoted',segment=i%2),
        event('word',segment=i%2,complete=True),event('progress',segment=i%2)] for i in range(300)),[]))],mappers=one)
    put('skip-nonprovider-progress',[batch(event('progress',segment=1,evidence='Resynchronized'),
        event('unmatched'),event('progress',segment=7,evidence='AlreadyComplete'))])
    for offset in (None,0,1,999999999,1000000000,2**53-1,2**53,2**53+1,2**63-1,2**63,U64):
        for pts in (0,1,U64):
            put('integer-ns-to-f64',[batch(event('promoted',pts=pts,audio_offset=offset)),
                batch(event('word',pts=pts,audio_offset=offset),event('progress',pts=pts,audio_offset=offset),
                    event('unreported',pts=pts,audio_offset=offset,evidence='Resynchronized'),
                    event('unmatched',pts=pts,audio_offset=offset))])
    for name in ('','ctx\x00name','é'*512,'é'*513):
        put('constructor-name',[batch(event('promoted'))],mappers=[dict(context=0,context_id=name,append=True,max_anchors=256)])
    for outcome,source,span,position,word in itertools.product(('Pending','Succeeded'),(None,'','原文'),
            (None,[U64,0],[0,U64],[7,2]),(0,U64),(None,'','😊')):
        put('diagnostic-option-and-u64-fields',[batch(event('promoted')),
            batch(event('unreported',outcome=outcome,source=source,source_span=span,display_pos=position,
                        raw_pos=U64,generation=U64,word=word,evidence='Resynchronized'),
                  event('unmatched',outcome=outcome,word=word))])
    for segment in (2,4,6):
        put('segment-identity-is-not-rewritten-to-context',[batch(event('promoted',segment=segment)),
            batch(event('word',segment=segment,complete=True),event('progress',segment=segment))])
    put('skipped-optional-inner-pts',[batch(event('skipped',inner_pts=None,pts=U64),event('skipped',inner_pts=U64,pts=1))])
    for destination,raw,display,timed,outcome in itertools.product((None,'','speaker\x00id'),('', '<b>x</b>'),
            ('','é café'),(False,True),('Pending','Succeeded')):
        put('skipped-options',[batch(event('skipped',destination=destination,original=raw,display=display,timed_spaces=timed,outcome=outcome))])
    for first,second in itertools.product(range(2),repeat=2):
        put('shared-identities-across-instances',[
            batch(event('promoted',context=first*2,segment=first*4),mapper=first),
            batch(event('skipped',context=second*2,segment=second*4),event('unmatched',context=second*2),mapper=second),
            batch(event('word',context=first*2,segment=first*4,complete=True),
                  event('progress',context=first*2,segment=first*4),mapper=first)])
    for count in (255,256,257):
        put('original-default-anchors',[batch(*(event('promoted',segment=8+i) for i in range(count)))],extra_segments=count)
    rng=random.Random(0x4652414d4553)
    for _ in range(96):
        seq=[event('promoted')]
        for _ in range(10):
            seq.append(event(rng.choice(['word','unreported','progress','skipped','unmatched']),
                source=rng.choice([None,'','a',' é\x00b ']),word=rng.choice([None,'','word','你好']),
                evidence=rng.choice(['ProviderReport','Resynchronized','UnreportedRemainder','AlreadyComplete']),
                suppress=bool(rng.randrange(2)),append=bool(rng.randrange(2)),spaces=bool(rng.randrange(2)),
                timed_spaces=bool(rng.randrange(2)),pts=rng.getrandbits(64),audio_offset=rng.choice([None,rng.getrandbits(64)])))
        put('seeded-flags-and-timing',[batch(*seq)])
    if len({label for label,_ in rows})!=len(rows):raise ValueError('duplicate direct mapper input label')
    return rows
