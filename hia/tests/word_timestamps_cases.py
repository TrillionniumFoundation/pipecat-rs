"""Independent timestamp inputs; all expected words and bits come from original Rust."""
from __future__ import annotations
import hashlib, itertools, json, random, re, struct
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
BITS=(0,0x8000000000000000,1,0x8000000000000001,0xfffffffffffff,
      0x10000000000000,0x3ff0000000000000,0xbff0000000000000,
      0x3fd5555555555555,0x7fefffffffffffff,0xffefffffffffffff,
      0x7ff0000000000000,0xfff0000000000000,0x7ff8000000000000,
      0xfff8000000000000,0x7ff8000012345678,0x7ff0000000000001,
      0xfff0000000000001,0x0123456789abcdef,0xfedcba9876543210)

def wire(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()

def input_digest(rows):
    h=hashlib.sha256()
    for label,case in rows:
        for raw in (label.encode(),wire(case)):
            h.update(struct.pack('<Q',len(raw)));h.update(raw)
    return h.hexdigest()

def cases():
    rows=[]
    def put(label,texts,bits=None):
        values=bits if bits is not None else [BITS[(len(rows)+i)%len(BITS)] for i in range(len(texts))]
        rows.append((label+'/'+str(len(rows)),dict(tokens=[dict(text=text,timestamp_bits=value)
                      for text,value in zip(texts,values,strict=True)])))
    for words in [[],[''],[' ','\t','\n'],['!','?',','],['!','hello','!','world','.'],
                  ['hello',',',' ','world','!',' '],[' a ',' ','!','\t',' b\n','?'],
                  ['!',' ','A','B','!!'],['a','','b',''],['\0','a','\0'],
                  ['e','\u0301','!'],['\u0301','é'],['😊','猫','💡'],
                  ['⅓','½','Ⅸ','١','𝟠','²'],['<a>','word','</a>'],
                  ['<a>word</a>','<b>punctuation</b>','!','tail'],['<a','>','x'],
                  ['<','a>','!'],['<x>','</x>'],['<><a>','x','<<>'],
                  ['<x\ny>','<>','a<>b','<A','>'],['a','\r\n','!','\r\n']]:
        put('directed',words)
    whitespace=list(range(0x21))+[0x7f,0x85,0xa0,0x1680,0x180e,*range(0x2000,0x200c),
                               0x2028,0x2029,0x202f,0x205f,0x2060,0x3000,0xfeff]
    for cp in whitespace:
        c=chr(cp)
        for pattern in ([c+'A'+c],[c,'A',c],['A',c,'! ',c,'B'],[' '+c+' ',c],
                        [c+'<tag>A</tag>'+c,' '+c]):
            put('whitespace-U%04X'%cp,pattern)
    tags=['','<>','<a>','</a>','<!-- a -->','<![CDATA[A]]>','<a\nb>','<a','a>',
          '<<>','<<<','<><a>','<a><b>','<a>>','<é>','<3>','<\0>','<a<b>','<a>Q</a>']
    for a,b in itertools.product(tags,tags):
        put('markup-fragments',[a,'!',b,'Y',a+b])
    for bits in BITS:
        for words in (['A'],[' ','A','!'],['A',',','\t','B','?'],['<A>','⅓','<B>']):
            put('time-bits',words,[bits]+[bits^0x8000000000000000]*(len(words)-1))
    # Exhaust category range boundaries without predicting their classification.
    source=(ROOT/'rust/crates/pipecat-text/src/unicode_categories.rs').read_text()
    points=set()
    for name in ('LETTER','NUMBER','PUNCTUATION'):
        match=re.search(r'const '+name+r':[^=]+=\s*&\[(.*?)\];',source,re.S)
        if match is None:raise ValueError('original category table missing: '+name)
        for a,b in re.findall(r'\(0x([0-9a-f]+), 0x([0-9a-f]+)\)',match[1]):
            a,b=int(a,16),int(b,16)
            points.update((a-1,a,b,b+1))
    for cp in sorted(points):
        if not 0<=cp<=0x10ffff or 0xd800<=cp<=0xdfff:continue
        c=chr(cp);put('category-boundary-U%06X'%cp,[c,'!',' ','X',c])
    rng=random.Random(0x57545331)
    alphabet=['',' ','\t','\n','\u001c','\u0085','\u200b','\u3000','A','é','中','١','⅓',
              'Ⅻ','\u0301','\U0001fae8','!','—','…','"','<x>','</x>','<>','<<>','<x','\0']
    for _ in range(768):
        words=[''.join(rng.choice(alphabet) for _ in range(rng.randrange(7)))
               for _ in range(rng.randrange(19))]
        put('seeded-fragments',words,[rng.getrandbits(64) for _ in words])
    for n in (1024,8192,65536):
        put('many-empty-'+str(n),['']*n)
        put('many-words-'+str(n),['x']*n)
    for words in (['x'*1048576],[' '+'x'*1048574+' '],[' '*1048576],
                  ['<'+'x'*1048574+'>'],['x','!'*1048575],['\u3000'*349525+'A']):
        put('one-mib-boundary',words)
    put('outside-profile-reference-expansion',['x'*524288,'x'*524288,'!'])
    put('outside-profile-trimmed-expansion',[' '*524288,'A',' '*524288])
    put('outside-profile-row-extent',['']*65537)
    return rows
