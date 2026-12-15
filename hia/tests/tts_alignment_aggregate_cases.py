"""Complete-aggregate request traces; all expected observations come from Rust."""
from __future__ import annotations
import copy, hashlib, itertools, json, math, random, struct

# Contexts, slots, pending text; six AlignmentLimits; buffered words/bytes;
# pre-audio events/bytes. These are the unchanged original defaults.
DEFAULT = [32, 256, 1048576, 65536, 4096, 4096, 4096, 4000000, 3, 1024, 65536, 2048, 1048576]
U64 = 2**64 - 1

def wire(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode()

def input_digest(rows):
    h = hashlib.sha256()
    for label, case in rows:
        for raw in (label.encode(), wire(case)):
            h.update(struct.pack('<Q', len(raw))); h.update(raw)
    return h.hexdigest()

def bits(value): return struct.unpack('<Q', struct.pack('<d', value))[0]
def register(synthesis, display=None, original=None, kind='sentence', spaces=False):
    return dict(op='register', synthesis=synthesis, display=synthesis if display is None else display,
                original=(synthesis if display is None else display) if original is None else original,
                aggregated_by=kind, spaces=spaces)
def skip(display, original=None, destination=None, kind='skipped', spaces=True):
    return dict(op='skip', display=display, original=display if original is None else original,
                destination=destination, aggregated_by=kind, spaces=spaces)
def word(text, seconds=0.0, spaces=False, raw=None):
    return dict(op='word', text=text, seconds_bits=bits(seconds) if raw is None else raw, spaces=spaces)
def start(now=0, previous=0): return dict(op='start', now=now, previous=previous)
def finish(now=0, previous=0): return dict(op='finish', now=now, previous=previous)
def simple(op): return dict(op=op)

def cases():
    rows = []
    def put(label, events=(), **extra):
        case = dict(generation=7, append=True, reporting='words', language=None,
                    context_id='ctx', max_anchors=256, limits=list(DEFAULT),
                    events=copy.deepcopy(list(events)))
        case.update(copy.deepcopy(extra))
        rows.append((label + '/' + str(len(rows)), case))
    end = [simple('boundary'), simple('snapshot'), finish(99, 2), word('late'), simple('cancel'), simple('snapshot')]

    for reporting, append, spaces in itertools.product(('words','completion'), (False,True), (False,True)):
        put('basic-lifecycle', [register('Hello world', kind='custom', spaces=spaces),
            word('Hello'), word('world', .25, not spaces), start(), start(U64,U64),
            simple('finalize'), finish(90,80), *end], reporting=reporting, append=append)
        put('zero-audio', [register('Hello world'), word('Hello'), finish(20,30), *end],
            reporting=reporting, append=append)
        put('no-registration', [word('orphan'), start(5,3), finish(6,7), *end],
            reporting=reporting, append=append)
        put('cancel-pre-audio', [register('Hello'), word('Hello'), simple('cancel'), start(), *end],
            reporting=reporting, append=append)
    # The three service-backed event orders exercise genuine complete aggregates.
    for order in itertools.permutations(['register','word','start']):
        operations = {'register':register('Hello'), 'word':word('Hello',.25), 'start':start(100,20)}
        put('early-order-'+'-'.join(order), [operations[key] for key in order] + [finish(), *end])
    for now, previous in ((0,0),(0,1),(100,0),(2,100),(U64-1,0),(U64,0),(0,U64)):
        for early in (False,True):
            put('baseline', [register('a')] + ([word('a',0)] if early else []) +
                [start(now,previous), word('a',.5), start(1,1), finish(0,0), simple('boundary')])

    triples = [
        ('Pay five dollars','Pay $5','Pay <b>$5</b>'),
        ('forty two!','$42!','<b>$42!</b>'),
        ('Hello','HELLO','<b>HELLO</b>'),
        ('a b','a b','a unrelated'),
        ('<voice>hello world</voice>','hello world','<b>hello</b> world'),
        ('body-pump','BodyPump','<i>BodyPump</i>'),
        ('café É é','cafe E e','<b>cafe</b> E e'),
        ('你好，我是你的智能','你好，我是你的智能','你好，<b>我是</b>你的智能'),
        ('저는 여러분의 AI.','저는 여러분의 AI.','저는 여러분의 AI.'),
        ('Ａ Ⅰ ʼ é 가가','Ａ Ⅰ ʼ é 가가','Ａ Ⅰ ʼ é 가가'),
        ('a\x00b','a\x00b','<b>a\x00b</b>'),
        ('😊! $42','😊! $42','😊! $42'),
        ('one two three','one two three','one two three'),
        (' a  b ',' a  b ',' a  b '),
        ('a\u001cb','a\u001cb','a\u001cb'),
        ('','hello','hello'),('hello','','hello'),('hello','hello',''),
        ('','',''),(' ','\t\n','\u001c'),('<>','<>','<>'),('<a>','<a>','<a>'),
    ]
    for index,(tts,display,original) in enumerate(triples):
        for early,append in itertools.product((False,True),(False,True)):
            reports=[word(part, n*.125, bool(n%2)) for n,part in enumerate(['',tts,'two','a','b','world'])]
            events=[register(tts,display,original,kind='transform',spaces=bool(index%2))]
            events += reports+[start(4,9)] if early else [start(4,9)]+reports
            put('three-channels', events+[finish(),*end], append=append)
    for text in ('',' ','\t\n','\u001c','\u0085','\u00a0','\u200b','\u3000','<>','<b></b>'):
        put('empty-or-whitespace-display',[register('a',text,text),start(),word('a'),finish()])

    for before, middle, spaces, append in itertools.product((False,True),(False,True),(False,True),(False,True)):
        events=([skip('lead','<b>lead</b>','speaker',kind='code',spaces=spaces)] if before else [])
        events += [register('one',kind='first',spaces=spaces)]
        if middle: events += [skip('code','```code```','speaker',kind='code',spaces=spaces)]
        events += [register('two',kind='second',spaces=not spaces),skip('tail','<i>tail</i>',None),
                   word('one two',.1,spaces),start(10,20),word('two',.2),finish()]
        put('skipped-order',events,append=append)
    for first,second,report in [('a','b','a b'),('a a','a','a a a'),('one two','three four','two three'),
                               ('forty two','yes','forty two yes'),('a','b','unknown'),('a','a','a')]:
        for early in (False,True):
            events=[register(first),skip('separator'),register(second)]
            events += [word(report,.3),start()] if early else [start(),word(report,.3)]
            put('overflow-replay',events+[register('unknown'),word('unknown',.5),finish()])
    for spaces in (False,True):
        put('source-parts-spacing',[register('Pay five dollars','Pay $5','Pay <b>$5</b>',spaces=spaces),
            start(),word('Pay'),word('five',.1),word('dollars',.2),finish()])
        put('repeated-live-anchor-budget',[start()]+sum(([register('One. Two.',kind='custom',spaces=spaces),
            word('One. Two.')] for _ in range(20)),[])+[finish()], max_anchors=1)

    # Bit-pattern transport avoids JSON erasing NaN, signed zero or infinities.
    time_bits = [0,1,2,0x8000000000000000,0x8000000000000001,0x7ff0000000000000,
                 0xfff0000000000000,0x7ff8000000000000,0x7ff0000000000001,
                 bits(-.1),bits(.0000000009),bits(.000000001),bits(.1),bits(1/3),
                 bits(1e9),bits(float(2**64)/1e9)]
    near=float(2**64)/1e9
    for _ in range(4): near=math.nextafter(near,0.0);time_bits.append(bits(near))
    for raw,early,reporting in itertools.product(time_bits,(False,True),('words','completion')):
        put('timestamp-bits',[register('a')]+([] if early else [start(0,0)])+
            [word('a',raw=raw),start(1,1),finish(),simple('boundary')],reporting=reporting)
    for raw in time_bits:
        put('timestamp-error-priority',[register('a'),word('x'*4097,raw=raw),start(),finish()])

    # Constructor and operational validation retain the original limits and order.
    for axis in range(13):
        for limit in (0,1,2):
            configured=list(DEFAULT);configured[axis]=limit
            put('configured-limit',[register('a b a'),register('second'),word('a'),word('b'),
                skip('skip','original','dest'),start(),word('a'),finish(),*end],limits=configured)
    for axis in (0,1,3,4,5,6,7,8,9,10,11,12):
        configured=list(DEFAULT);configured[axis]=U64
        put('u64-limit',[register('a'),start(),word('a'),finish()],limits=configured)
    for context_name in ('','x','ctx\x00name','é'*512,'é'*513):
        put('context-name',[register('a'),start(),word('a'),finish()],context_id=context_name)
    for language in (None,'','en',' EN_us ','auto','zh-hant','é'*32,'é'*33):
        put('language-constructor',[register('One. Two.'),start(),word('One. Two.'),finish()],language=language)
    for anchors in (0,1,2,256,U64):
        put('anchor-budget',[register('a'),register('b'),start(),word('a b'),finish(),simple('snapshot')],max_anchors=anchors)
    for length in (0,1,127,128,129):
        for op in ('register','skip'):
            event=register('a',kind='x'*length) if op=='register' else skip('a',kind='x'*length)
            put('aggregation-name',[event,start(),word('a'),finish()])
    put('utf8-aggregation-name',[register('a',kind='é'*65),finish()])
    for generation in (0,1,2**32,2**63,U64-1,U64):
        put('generation',[register('a'),word('a'),start(),simple('cancel'),simple('cancel'),finish(),simple('snapshot')],generation=generation)
    for count in (255,256,257):
        put('default-slot-capacity',[register('a') for _ in range(count)]+[start(),finish()],max_anchors=256)
    put('default-slot-reuse',[start()]+sum(([register('a'),word('a')] for _ in range(300)),[])+[finish()],max_anchors=1)
    put('tiny-pending-events',[register('a'),register('b'),start(),finish()],limits=DEFAULT[:11]+[1,1048576])
    put('tiny-pending-event-bytes',[register('a'),start(),finish()],limits=DEFAULT[:12]+[2])
    for length in (4096,4097):
        put('word-byte-limit',[register('a'),word('x'*length),start(),finish()])
    for length in (65535,65536,65537):
        put('text-byte-boundary',[register('a'*length),start(),finish()])
    put('large-utf8-text',[register('😊'*16384),start(),finish()])
    put('large-markup-source',[register('a'*65000,'a'*65000,'<b>'+'a'*65000+'</b>'),start(),finish()])
    put('pending-text-byte-limit',[register('a'*65536) for _ in range(5)]+[start(),finish()])
    put('leading-skipped-budget',[skip('a'*65536, 'b'*65536, 'c'*65536),register('a'),start(),word('a'),finish()])

    rng=random.Random(0x545453414747)
    tokens=['a','b','two','forty','$42','café','É','Ⅰ','你好','가','😊','-','?','<b>x</b>','a\x00b']
    for index in range(192):
        events=[]
        for position in range(12):
            choice=rng.randrange(9);text_value=' '.join(rng.choices(tokens,k=rng.randrange(1,4)))
            if choice in (0,1,2):events.append(register(text_value,kind=rng.choice(['sentence','custom','code']),spaces=bool(rng.randrange(2))))
            elif choice==3:events.append(skip(text_value,destination=rng.choice([None,'','speaker']),spaces=bool(rng.randrange(2))))
            elif choice in (4,5):events.append(word(rng.choice(tokens+['',text_value]),position/16, bool(rng.randrange(2))))
            elif choice==6:events.append(start(rng.randrange(10),rng.randrange(10)))
            elif choice==7:events.append(simple('finalize'))
            else:events.append(simple('snapshot'))
        events += [finish(rng.randrange(10),rng.randrange(10)),simple('boundary'),simple('snapshot')]
        put('seeded-complete-aggregate-trace',events,append=bool(index%2),reporting='completion' if index%7==0 else 'words')
    if len({label for label,_ in rows}) != len(rows): raise ValueError('duplicate trace label')
    if any(len(wire(case)) > 4*1048576 for _,case in rows): raise ValueError('unexpected trace transport size')
    return rows
