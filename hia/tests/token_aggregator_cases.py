"""Static public Token-mode traces only; this module contains no expected behavior."""
import hashlib,itertools,json,random

MAX=1048576
def wire(value):return json.dumps(value,ensure_ascii=False,separators=(',',':')).encode()
def input_digest(rows):
    digest=hashlib.sha256()
    for label,value in rows:
        for raw in (label.encode(),wire(value)):
            digest.update(len(raw).to_bytes(8,'little'));digest.update(raw)
    return digest.hexdigest()

def cases():
    rows=[]
    def add(label,kind,ops,*,tags=(),language=None):
        rows.append((label,dict(kind=kind,mode='token',language=language,tags=[list(x) for x in tags],ops=ops)))
    tail=[['text'],['language'],['aggregation_type'],['flush'],['flush'],['reset'],
          ['aggregate',''],['aggregate',' final '],['interrupt'],['aggregate','again'],['flush']]
    samples=['',' ','   ','\t\r\n','x',' x ','a\x00b',' I.','Next!','word?','…','中😀e\u0301',
             '<','>','<>','<x>','a<x>b','<x','x>','<<a>>','<x><y>','a<one> b<two>c',
             '[','[[',']',']]','[[a]]','x[[a]]y','x[[a','x]]y','aaaaa','aabbbaaa',
             '«','»','«中😀»','x«中.。»y','<a>.<b>!','\x1c x \x1f','\u2000 x \u3000']
    configurations=[(),(('<','>'),),(('[',' ]'),),(('[[',']]'),),(('aa','bb'),),
        (('a','a'),),(('',''),),(('','x'),),(('x',''),),(('«','»'),),
        (('😀[',']😀'),),(('<','>'),('[',']')),(('[',']'),('<','>')),
        (('<','>'),('<x','x>')),(('never','end'),('<','>')),(('x','y'),('',''))]
    for kind in ('simple','skip'):
        for i,text in enumerate(samples):
            add(f'{kind}/whole/{i}',kind,[['aggregate',text]]+tail,tags=(('<','>'),))
            add(f'{kind}/scalars/{i}',kind,[['aggregate',c] for c in text]+tail,tags=(('<','>'),))
    for ti,tags in enumerate(configurations):
        for si,text in enumerate(samples):
            add(f'skip/tags/{ti}/{si}', 'skip', [['aggregate',text]]+tail,tags=tags)
            for split in sorted({0,1,len(text)//2,len(text)}):
                add(f'skip/split/{ti}/{si}/{split}','skip',
                    [['aggregate',text[:split]],['aggregate',''],['aggregate',text[split:]]]+tail,tags=tags)
    for tags in [(('abcdef','END'),),(('a'*16,'b'*17),),(('é中😀','»'),),
                 (('e\u0301x','!'),),(('aaaa','baaa'),),(('abab','baba'),)]:
        start,end=tags[0]
        for i in range(len(start)+1):
            for j in range(len(end)+1):
                add(f'proper-prefix/{start!r}/{i}/{j}','skip',
                    [['aggregate','prefix '+start[:i]],['aggregate',start[i:]+' middle '],
                     ['text'],['aggregate',end[:j]],['aggregate',end[j:]+' suffix']]+tail,tags=tags)
    whitespace=[9,10,11,12,13,32,133,160,5760,*range(8192,8203),8232,8233,8239,8287,12288]
    languages=[None,'',' ','AUTO','aUtO-ZZ','EN_us','-x','_x','  DE_de  ','zh-Hant-TW',
               'sr_Latn_RS','x_PRIVATE','xx','\x1cEN\x1f','en\x00_US','İ','İ_EN','Σ','ΟΣ',
               'ΟΣ_XX','ΟΣ\u0301','ΟΣ\u0301Α','ΣΣ','Σ1','AΣ1','AΣ\u0345','AΣ\u0345A',
               'AΣ\u200d','AΣ\u200dA','K','ẞ','ǅ','中文','😀','𐐀𐐁','\u212a_zz',
               'AUTO\u200b','\ufeffEN','en—US']
    languages += [chr(cp)+'EN_US'+chr(cp) for cp in whitespace+[28,29,30,31,6158,8203,65279]]
    for kind in ('simple','skip'):
        for i,language in enumerate(languages):
            ops=[['aggregate','  <held'],['text'],['set_language',language],['language'],
                 ['aggregate',' text> tail'],['set_language',None],['set_language','DE_de'],
                 ['reset'],['language'],['aggregate','<again'],['interrupt'],['language']]+tail
            add(f'{kind}/language/{i}',kind,ops,tags=(('<','>'),),language=language)
    for cp in whitespace+[0,28,29,30,31,127,6158,8203,65279,0x10ffff]:
        text=chr(cp)
        for tags in [(('<','>'),),(('[[',']]'),),(('','x'),)]:
            add(f'skip/trim/{cp}/{tags!r}','skip',
                [['aggregate','  '+text+' '+tags[0][0]+'  '],['text'],['set_language','fr_CA'],
                 ['text'],['flush'],['aggregate',tags[0][0]+' '+text+' '],['text'],['reset']]+tail,tags=tags)
    choices=[['aggregate','<'],['aggregate','>'],['aggregate','x'],['aggregate','<x>'],
             ['aggregate',''],['flush'],['reset'],['interrupt'],['set_language','tr_TR']]
    for i,sequence in enumerate(itertools.product(range(len(choices)),repeat=3)):
        add(f'lifecycle/{i}','skip',[choices[x] for x in sequence]+tail,tags=(('<','>'),))
    rng=random.Random(0x54414731)
    atoms=['a','b','x',' ','<','>','[',']','\t','\r','\n','\x00','é','中','😀','«','»','e\u0301']
    for i in range(320):
        ops=[]
        for _ in range(18):
            op=rng.randrange(12)
            if op<8:ops.append(['aggregate',''.join(rng.choice(atoms) for _ in range(rng.randrange(14)))])
            else:ops.append([['flush'],['reset'],['interrupt'],['set_language',rng.choice(languages)]][op-8])
        add(f'random/{i}','skip',ops+tail,tags=rng.choice(configurations),language=rng.choice(languages))
    add('native-profile/simple/one-mib','simple',[['aggregate','x'*MAX],['aggregate','😀'*(MAX//4)]]+tail)
    add('native-profile/skip/no-tags/near-one-mib','skip',[['aggregate','x'*(MAX-130)]]+tail)
    add('native-profile/tags/128','skip',[['aggregate','s127'],['aggregate','tail']]+tail,
        tags=[('s'+str(i),'e'+str(i)) for i in range(128)])
    add('native-profile/delimiters/256','skip',
        [['aggregate','a'*255],['text'],['aggregate','a'],['aggregate','z'],
         ['aggregate','b'*255],['aggregate','b'],['aggregate','tail']]+tail,
        tags=(('a'*256,'b'*256),))
    add('long-open-tag','skip',[['aggregate','<'],['aggregate','x'*8192],['set_language','FR'],
        ['aggregate','y'*8192],['text'],['aggregate','>tail']]+tail,tags=(('<','>'),))
    return rows
