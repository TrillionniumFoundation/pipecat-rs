"""Full public sequencer stimuli; all expected results come from original Rust."""
from __future__ import annotations
import copy,hashlib,itertools,json,random,re,struct
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
DEFAULT=[32,256,1048576,65536,4096,4096,4096,4000000,3]
MAX=2**64-1
def wire(value):return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
def input_digest(rows):
    h=hashlib.sha256()
    for label,value in rows:
        for raw in (label.encode(),wire(value)):h.update(struct.pack('<Q',len(raw)));h.update(raw)
    return h.hexdigest()
def spec(generation=50,limits=None):return dict(generation=generation,limits=list(DEFAULT if limits is None else limits))
def op(name,owner=0,**fields):return dict(op=name,owner=owner,**fields)
def opened(handle='a',append=True,owner=0):return op('open',owner,handle=handle,append=append)
def spoken(text,context='a',owner=0,display=None,llm=None,spaces=False):
    return op('spoken',owner,context=context,tts=text,display=text if display is None else display,llm=text if llm is None else llm,spaces=spaces)
def skipped(text,context='a',owner=0,raw=None,destination=None):
    return op('skipped',owner,context=context,text=text,raw_text=text if raw is None else raw,destination=destination)
def word(text,context='a',owner=0,pts=0,spaces=False):return op('word',owner,context=context,word=text,pts=pts,spaces=spaces)
def close(context='a',owner=0,pts=0):return op('close',owner,context=context,pts=pts)

def contracts():
    return [
      ('skipped_slot_waits_behind_words_and_inherits_even_zero_pts',
       [opened(),spoken('Hello world'),skipped('code',raw='<code>code</code>',destination='speaker'),word('Hello'),word('world')]),
      ('skipped_only_text_is_never_a_provider_report',[opened(append=False),skipped('code'),close(pts=123)]),
      ('merged_overflow_crosses_slots_without_recursion',[opened()]+[spoken(x) for x in ('11','22','33','44')]+[word('11223344',pts=10)]),
      ('missing_event_completes_only_when_the_next_slot_matches',[opened(),spoken('number is'),spoken('4111',llm='<card>4111</card>'),word('number'),word('4111',pts=5)]),
      ('arbitrary_words_do_not_force_complete_or_leak_into_context',[opened(),spoken('hello world'),word('secret'),op('snapshot'),word('hello',pts=1)]),
      ('context_close_exposes_unreported_suffix_and_revokes_late_events',[opened(),spoken('hello world'),word('hello',pts=100),close(pts=200),word('world',pts=201)]),
      ('closing_multiple_slots_releases_skipped_in_registration_order',[opened(),spoken('one'),skipped('code'),spoken('two'),close()]),
      ('simultaneous_contexts_never_consume_each_others_words',[opened(),opened('b',False),spoken('one'),skipped('code'),spoken('two','b'),word('two'),word('two','b',pts=1),word('one',pts=2),close(pts=3),close('b',pts=3)]),
      ('context_close_does_not_finish_other_context',[opened(),opened('b'),spoken('one'),spoken('two','b'),close('b'),word('one',pts=1)]),
      ('spacing_and_append_intent_are_metadata_not_spoken_history',[opened(append=False),spoken('你好世界'),word('你好',spaces=True),close()]),
      ('interruption_drops_every_slot_and_old_generation_ids',[opened(),spoken('hello'),skipped('code'),op('interrupt'),word('hello'),spoken('hello'),opened('new'),spoken('hello','new'),word('hello','new',pts=1)]),
      ('word_and_registration_limits_are_transactional',[opened(),opened('refused'),spoken('hello!'),spoken('hello'),skipped('x'),word('hello!'),word('hello')]),
      ('invalid_projection_does_not_allocate_slot_or_consume_segment_identity',[opened(),spoken('hello',llm='wrong'),spoken('hello'),close()]),
      ('completed_aggregate_api_has_no_speculative_streaming_passthrough',[opened(),word('hello'),spoken('hello'),close()]),
      ('generation_exhaustion_preserves_pending_state',[opened(),spoken('one'),op('interrupt'),word('one')]),
      ('independent_sequencers_cannot_consume_each_others_context_ids',[opened(),opened('b',owner=1),spoken('one'),spoken('one','b',owner=1),word('one','a',owner=1),word('one','b',owner=1)])]

def cases():
    rows=[]
    def put(label,events=(),instances=None):
        value=dict(instances=copy.deepcopy([spec()] if instances is None else instances),operations=copy.deepcopy(list(events)))
        rows.append((label+'/'+str(len(rows)),value))
    names=set()
    for name,events in contracts():
        instances=[spec()]
        if name=='word_and_registration_limits_are_transactional':
            limits=list(DEFAULT);limits[:3]=[1,1,15];limits[6]=5;instances=[spec(0,limits)]
        if name=='generation_exhaustion_preserves_pending_state':instances=[spec(MAX)]
        if name=='independent_sequencers_cannot_consume_each_others_context_ids':instances=[spec(),spec()]
        put('upstream-contract/'+name,events,instances);names.add(name)
    original=(ROOT/'rust/crates/pipecat-text/tests/sequencer_contract.rs').read_text()
    if names!=set(re.findall(r'#\[test\]\s*fn\s+(\w+)\(',original)):
        raise ValueError('upstream public sequencer contract inventory changed')
    put('no-context-observation',[op('snapshot'),op('interrupt'),op('snapshot'),op('interrupt')])
    for generation in (0,1,2**32,2**63,MAX-1,MAX):
        events=[opened(),spoken('a b'),opened('foreign',owner=1),op('interrupt'),word('x'*4097),
                word('x'*4097,'foreign'),skipped('x'*65537),close(),opened('new'),
                spoken('a','new'),word('a','new',pts=MAX),close('new'),word('x'*4097,'new'),
                opened('after'),spoken('z','after'),op('interrupt'),op('snapshot')]
        put('generation-owner-error-priority',events,[spec(generation),spec(generation)])
    for append,spaces in itertools.product((False,True),repeat=2):
        events=[opened(append=append),opened('b',not append),spoken('a b',spaces=spaces),
            skipped('skip-a',raw='<b>skip-a</b>',destination='声'),spoken('c d','b'),
            skipped('skip-b','b'),word('c','b',pts=0,spaces=not spaces),close('b',pts=MAX),
            word('a',pts=9,spaces=not spaces),word('b',pts=8),close(),op('snapshot')]
        put('blocked-complete-context-global-fifo',events)
    for index in range(9):
        for value in (0,1,2,3,MAX):
            limits=list(DEFAULT);limits[index]=value
            if value==0 and index!=8:put('invalid-constructor-axis',instances=[spec(50,limits)]);continue
            events=[opened(),spoken('a b a'),skipped('secret',raw='<x>secret</x>',destination='d'),
                    spoken('c'),word('a',spaces=True),word('secret'),word('c'),close(),opened('next'),spoken('x','next'),close('next')]
            put('semantic-limit-axis-'+str(index),events,[spec(50,limits)])
    for axis in (0,1,2,3,4,5,6,7):
        limits=list(DEFAULT);limits[axis]=0
        put('invalid-original-config-no-owner-issuance',instances=[spec(7,limits),spec(7)])
    limits=list(DEFAULT);limits[0]=2;limits[1]=1;limits[2]=9;limits[3]=4;limits[6]=2
    put('all-original-error-precedence',[opened(),opened('b'),opened('c'),spoken('abcde'),
        spoken('abc'),spoken('abcde'),skipped('abcde'),skipped('x'),word('abc'),
        close(),word('abcde'),spoken('abcde'),skipped('abcde'),op('interrupt'),word('abcde','b')],[spec(0,limits)])
    texts=['',' ','\t\n','a','a b',' a  b ','a\u001cb','<voice>a b</voice>','<a>','<>','a <3 b',
           'a------ b','body-pump','BODYPUMP','café É é','你好，我是你的智能','저는 여러분의 AI.',
           'don’t “café” – İstanbul','Ａ Ⅰ ʼ é 가가','😊! $42','a\x00b','<b>4111</b>']
    for text,append in itertools.product(texts,(False,True)):
        events=[opened(append=append),opened('b',not append),spoken(text),spoken(text,'b'),
            word(''),word('secret'),word('a'),word(text,'b',pts=MAX,spaces=True),
            skipped('<!--skip-->','b',destination=''),close('b'),word(text),close(),close(),op('interrupt')]
        put('markup-unicode-empty-cross-context',events)
    for tts,display,llm in [('forty two','$42','<b>$42</b>'),('body pump','BodyPump','BodyPump'),
            ('hello','hello','wrong'),('<voice>a b</voice>','a b','<b>a b</b>'),('','source','source'),('a','','')]:
        for complete_first in (False,True):
            events=[opened(),opened('b'),spoken('blocker'),spoken(tts,'b',display=display,llm=llm),
                    word('forty','b'),word('two','b'),word('bodypump','b'),word('a','b')]
            events += [close('b'),word('blocker')] if complete_first else [word('blocker'),close('b')]
            events += [close(),op('snapshot')]
            put('alignment-provenance-barriers',events)
    for destination in (None,'','speaker','é😀','x'*65536,'x'*65537):
        put('skipped-option-byte-limits',[opened(),skipped('',destination=destination),spoken('x'),
            skipped('secret',raw='<b>secret</b>',destination=destination),close(pts=0)])
    for n in (0,1,31,32,33,64):
        events=[opened('c'+str(i),bool(i%2)) for i in range(n)]
        for i in range(min(n,32)-1,-1,-1):events.extend([spoken(str(i),'c'+str(i)),close('c'+str(i),pts=i)])
        events+=[opened('reuse'),spoken('end','reuse'),close('reuse'),op('interrupt')]
        put('default-context-capacity',events)
    for count in (1,255,256,257):
        events=[opened(),opened('b')]+[spoken('x','a' if i%2==0 else 'b') for i in range(count)]
        events += [close('b'),op('snapshot'),close(),op('snapshot'),spoken('closed'),op('interrupt')]
        put('default-slot-capacity-and-retained-complete',events)
    for n in (65535,65536,65537):
        put('max-original-text-boundary',[opened(),spoken('a'*n),word('a'*4096),close(),op('interrupt')])
    for n in (4095,4096,4097):
        put('max-original-word-boundary',[opened(),spoken('a'*8192),word('a'*n),close()])
    for lookahead in (0,1,2,3,4,4096,MAX):
        limits=list(DEFAULT);limits[8]=lookahead
        put('lookahead-does-not-silently-change-configuration',[opened(),spoken('a b c d'),word('d'),close()],[spec(0,limits)])
    rng=random.Random(0x4147475245474154)
    tokens=['a','b','two','11','22','$42','forty','café','cafe','É','Ⅰ','ⅰ','가','你好','-','?','😊','<b>','</b>']
    for trial in range(288):
        specs=[spec(rng.choice((0,1,50,MAX-1,MAX))) for _ in range(2)]
        events=[opened('a0',bool(trial&1)),opened('a1',bool(trial&2)),opened('b0',bool(trial&4),1)]
        handles=[('a0',0),('a1',0),('b0',1)]
        for step in range(24):
            handle,issued=rng.choice(handles);owner=issued if rng.randrange(5) else 1-issued
            kind=rng.randrange(10);text=rng.choice(tokens)
            if kind<3:
                whole=' '.join(rng.choices(tokens,k=rng.randrange(1,4)))
                events.append(spoken(whole,handle,owner,spaces=bool(rng.randrange(2))))
            elif kind<6:events.append(word(text,handle,owner,pts=rng.choice((0,1,10,MAX)),spaces=bool(rng.randrange(2))))
            elif kind==6:events.append(skipped(text,handle,owner,raw='<s>'+text+'</s>',destination=rng.choice((None,'','out'))))
            elif kind==7:events.append(close(handle,owner,pts=step))
            elif kind==8:events.append(op('interrupt',owner))
            else:
                new='h'+str(step);events.append(opened(new,bool(rng.randrange(2)),owner));handles.append((new,owner))
        events += [op('snapshot',0),op('snapshot',1)]
        put('seeded-multi-context-lifecycle',events,specs)
    if len({label for label,_ in rows})!=len(rows):raise ValueError('duplicate case labels')
    if any(len(wire(value))>1<<20 for _,value in rows):raise ValueError('case exceeds bounded oracle input transport')
    return rows
