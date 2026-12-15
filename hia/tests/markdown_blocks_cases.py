"""Inputs only: public Markdown block-method traces; no expected filtering."""
import hashlib,itertools,json,random

T=chr(96)*3
def wire(value):return json.dumps(value,ensure_ascii=False,separators=(',',':')).encode()
def input_digest(rows):
    sha=hashlib.sha256()
    for label,value in rows:
        for raw in (label.encode(),wire(value)):sha.update(len(raw).to_bytes(8,'little'));sha.update(raw)
    return sha.hexdigest()

def cases():
    rows=[]
    def add(label,ops):rows.append((label,dict(ops=ops)))
    seeds=[[],[['code',T]],[['tables','<table>']],[['code',T],['tables','<table>']],
           [['interrupt']],[['code',T],['tables','<table>'],['interrupt']],
           [['code',T],['reset']],[['tables','<table>'],['reset']]]
    probes=[['code','probe'],['tables','probe'],['code',T+' tail '],
            ['tables','head</table> tail '],['reset'],['code',' final '],['tables',' final ']]
    samples=['',' ','\t\r\n','x',' x ','a\x00b',chr(96),chr(96)*2,T,T+'tail',
             ' '+T+'a'+T+' z','x'+T+'a','x'+T+'a'+T+'y',' x '+T+'a'+T+' y ',
             'x'+T+'a'+T+'b'+T+'c'+T+'d',chr(96)*4,chr(96)*5,chr(96)*6,chr(96)*7,
             '<table>','</table>','<TABLE> x </tAbLe>','x<table>a</table>y',
             '<table><table>x</table>z</table>','head</table> tail</TABLE> last',
             '<table class=x>x</table>','< table>x</table>','<table >x</table>',
             '<table\n>x</table>','\n<table>\na\x00b\n</table>\n',
             '<table>x</table><table>y</table>z<table>',
             '\u2000中文'+T+'代码'+T+'😀\u3000','\x1c'+T+'hidden',
             '\u200b'+T+'hidden','\u0085'+T+'hidden','\ufeff'+T+'hidden']
    for index,seed in enumerate(seeds):
        for op in ('code','tables'):
            for number,text in enumerate(samples):add(f'seed-{index}/{op}/{number}',seed+[[op,text]]+probes)
    whitespace=list(range(9,14))+[32,133,160,5760]+list(range(8192,8203))+[8232,8233,8239,8287,12288]
    for cp in whitespace+[0,28,29,30,31,127,6158,8203,65279,0x10ffff]:
        c=chr(cp)
        for i,seed in enumerate(seeds):
            add(f'whitespace/{cp}/{i}',seed+[['code',c+T+'q'],['code',T+c+'tail'+c],
                 ['tables',c+'body'+c],['tables',c+'<table>x</table>'+c]]+probes)
    variants=[''.join(c.upper() if mask>>i&1 else c for i,c in enumerate('table')) for mask in range(32)]
    for i,a in enumerate(variants):
        for j,b in enumerate(variants):
            add(f'table-case/{i}/{j}',[['tables','a<'+a+'>x</'+b+'>b'],
                ['tables','<'+a+'>'],['tables','x</'+b+'>z']]+probes)
    choices=[['code',T],['code','x'+T+'y'+T+'z'],['tables','<table>'],
             ['tables','a</table>b'],['interrupt'],['reset']]
    for i,sequence in enumerate(itertools.product(range(len(choices)),repeat=3)):
        add(f'interleave/{i}',[choices[x] for x in sequence]+probes)
    rng=random.Random(0x4d424b31)
    atoms=['x',' ',T,chr(96),'<table>','</table>','<TABLE>','</TABLE>',
           '\n','\t','\r','\x00','\x1c','\u2000','\u3000','中','😀']
    for i in range(384):
        ops=[]
        for _ in range(12):
            op=rng.randrange(6)
            ops.append([('code','tables')[op%2],''.join(rng.choice(atoms) for _ in range(rng.randrange(13)))]
                       if op<4 else [['interrupt'],['reset']][op-4])
        add(f'random/{i}',ops+probes)
    for size in (1048575,1048576,1048577):
        add(f'extent/{size}/code',[['code','x'*size]]+probes)
        add(f'extent/{size}/tables',[['tables','x'*size]]+probes)
    return rows
