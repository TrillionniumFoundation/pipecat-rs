"""Independent tracker requests; expected states come only from original Rust."""
from __future__ import annotations
import copy,hashlib,itertools,json,random,struct
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
SOURCE_TRACES=ROOT/'rust/crates/pipecat-text/tests/fixtures/alignment_source_traces.json'
DEFAULT=[65536,4096,4096,4096,4000000,3]
def wire(value):return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
def input_digest(rows):
    h=hashlib.sha256()
    for label,case in rows:
        for raw in (label.encode(),wire(case)):h.update(struct.pack('<Q',len(raw)));h.update(raw)
    return h.hexdigest()
def add(word,generation=1):return dict(op='add',generation=generation,word=word)
def complete(overflow=None,generation=1):return dict(op='complete',generation=generation,overflow=overflow)
def reset(generation):return dict(op='reset',generation=generation)
def belongs(word):return dict(op='belongs',word=word)
def cases():
    rows=[]
    def put(label,tts='',display=None,llm=None,events=(),generation=1,**extra):
        value=dict(tts=tts,display=display,llm=llm,generation=generation,events=copy.deepcopy(list(events)),**copy.deepcopy(extra))
        rows.append((label+'/'+str(len(rows)),value))
    for trace in json.loads(SOURCE_TRACES.read_text())['traces']:
        if trace['class']!='WordCompletionTracker':continue
        cfg=trace['config'];generation=1;events=[]
        for op in trace['operations']:
            method=op['method']
            if method=='reset':generation+=1;events.append(reset(generation))
            elif method=='word_belongs_here':events.append(belongs(op['args'][0]))
            elif method=='add_word_and_check_complete':events.append(add(op['args'][0],generation))
            else:raise ValueError('unknown upstream method '+method)
        put('upstream/'+trace['test'],cfg['tts_text'],cfg['user_facing_text'],cfg['llm_text'],events)
    texts=['',' ','\t\n','a','a b',' a  b ','a\u001cb','<voice>a b</voice>','<a>','<>','a <3 b',
           'a------ b','body-pump','BODYPUMP','café É é','你好，我是你的智能','저는 여러분의 AI.',
           'don’t “café” – İstanbul','Ａ Ⅰ ʼ é 가가','😊! $42','a\x00b']
    for text,present,show in itertools.product(texts,(False,True),(False,True)):
        llm=text if present else None;display=text if show else None
        events=[belongs(''),add(''),belongs('a'),add('a'),add('b'),complete(),add('late'),complete('tail'),
                reset(1),reset(0),add('stale',0),reset(2),add(text,2),complete('extra',2)]
        put('empty-markup-unicode',text,display,llm,events)
    for generation in (0,1,2**32,2**63,2**64-2,2**64-1):
        newer=min(generation+1,2**64-1);other=0 if generation else 1
        events=[add('a',other),complete('b',other),reset(generation),reset(other),
                add('a',generation),reset(newer),add('b',generation),complete(None,newer),
                add('x'*4097,newer),complete('x'*4097,newer),add('',newer),complete('',newer)]
        put('generation-boundaries','a b','a b','a b',events,generation=generation)
    for overflow in (None,'',' ','\u001c','a','new word','é😀','x'*4096,'x'*4097):
        for llm in (None,'a b'):
            put('force-state','a b','a b',llm,[complete(overflow),complete(overflow),add('a'),add('x'*4097),reset(2),add('a',2),complete(overflow,2)])
    for axis,values in ((0,(0,1,2,7)),(1,(0,1,2,3)),(2,(0,1,2,3)),(3,(0,1,2,5)),(4,(0,1,2,3,8,16,32)),(5,(0,1,2,3))):
        for value in values:
            limits=list(DEFAULT);limits[axis]=value
            put('semantic-limits','a b a b','a x a b',None,[add('a'),belongs('123456'),add('123456'),complete('123456'),reset(2)],limits=limits)
    return _remaining(rows,put)

def _remaining(rows,put):
    segments=[dict(original='$42',tts='forty two',start=0,end=3),dict(original='!',tts='!',start=3,end=4)]
    for has_llm,premap in itertools.product((False,True),([],['forty'],['forty','two'],['forty','two','!'])):
        put('from-map-explicit','forty two!','$42!','<b>$42!</b>',
            [belongs('forty'),add('forty'),add('two'),add('!'),complete('extra'),reset(2),add('forty',2),complete(None,2)],
            constructor='from_map',segments=segments,has_llm=has_llm,map_events=premap)
    for field,value in (('original','$43'),('tts','thirty'),('start',1),('end',4)):
        wrong=copy.deepcopy(segments);wrong[0][field]=value
        put('from-map-invalid','forty two!','$42!',None,constructor='from_map',segments=wrong)
    for tts in ('a b','<voice>a b</voice>','body-pump','😊 !'):
        for has_llm in (False,True):
            put('from-map-automatic',tts,tts,tts,[add(tts),complete(),reset(2),add('',2)],constructor='from_map',has_llm=has_llm,map_events=[''])
    put('unaligned','hello','hello','unrelated',[add('hello')])
    put('large-original-text','a'*65536,None,None,[belongs('a'*4096),add('a'*4096),complete(),add('late')])
    put('large-unclosed-markup','<'*65536,None,None,[belongs('<'),complete(),reset(2)])
    put('large-utf8','😊'*16384,None,'😊'*16384,[add('😊'*1024),complete(),reset(2)])
    put('oversize-input-text','a'*65537,None,None,[])
    put('from-map-empty-spans','','','',[complete(),reset(2)],constructor='from_map',segments=[dict(original='',tts='',start=0,end=0) for _ in range(4096)])
    rng=random.Random(0x574f5244434f4d50);tokens=['a','a','b','two','$42','forty','café','cafe','É','Ⅰ','ⅰ','가','你好','-','?','😊','<b>','</b>']
    for index in range(384):
        text=''.join(rng.choice(tokens)+rng.choice([' ',' ','\t','\n','\u001c','']) for _ in range(rng.randrange(1,9)))
        tts=text if index%3 else '<voice>'+text+'</voice>'
        events=[];generation=1
        for position in range(12):
            word=rng.choice(tokens+['',text]);op=rng.randrange(6)
            if op==0:events.append(belongs(word))
            elif op==1:events.append(complete(rng.choice([None,'',word]),generation))
            elif op==2:events.append(reset(generation+1));generation+=1
            elif op==3:events.append(add(word,generation-1))
            else:events.append(add(word,generation))
        put('seeded-sequence',tts,text if index%2 else None,text if index%5 else None,events)
    if len({label for label,_ in rows})!=len(rows):raise ValueError('duplicate labels')
    if any(len(wire(case))>1<<20 for _,case in rows):raise ValueError('case exceeds request transport')
    return rows
