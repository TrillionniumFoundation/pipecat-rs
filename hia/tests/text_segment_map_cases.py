"""Deterministic test requests; all expected alignments come from actual original Rust."""
from __future__ import annotations
import hashlib,json,random,struct
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
SOURCE_TRACES=ROOT/"rust/crates/pipecat-text/tests/fixtures/alignment_source_traces.json"
DEFAULT=(65536,4096,4096,4096,4000000,3)
def packet(case):
    limits=tuple(case.get("limits",DEFAULT))
    out=bytearray(136)
    explicit=case.get("segments") is not None
    llm=case.get("llm")
    struct.pack_into("<9Q",out,0,0x31504d53,int(explicit),int(llm is not None),*limits)
    def add(text):
        raw=text.encode("utf-8") if isinstance(text,str) else bytes(text)
        start=len(out);out.extend(raw);return start,len(raw)
    for field,text in ((72,case["tts"]),(88,case["original"]),(104,llm or "")):
        struct.pack_into("<QQ",out,field,*add(text))
    if explicit:
        rows=[]
        for segment in case["segments"]:
            a,an=add(segment["original"]);b,bn=add(segment["tts"])
            rows.append((a,an,b,bn,segment["start"],segment["end"]))
        struct.pack_into("<QQ",out,120,len(out),len(rows))
        for row in rows:out.extend(struct.pack("<6Q",*row))
    return bytes(out)
def cases():
    out=[]
    source=json.loads(SOURCE_TRACES.read_text())
    for trace in source["traces"]:
        if trace["class"]!="TextSegmentMap":continue
        c=trace["config"]
        steps=[["reset",""] if op["method"]=="reset" else
               ["advance" if op["method"]=="advance_word" else "belongs",op["args"][0]]
               for op in trace["operations"]]
        out.append(dict(name=trace["test"],tts=c["tts_text"],original=c["original_text"],
                        llm=c.get("llm_text"),steps=steps))
    controls=[
      ("Your balance is forty two dollars","Your balance is $42","Your balance is <b>$42</b>",["Your","balance","is","forty","two","dollars"]),
      ("I love to count <spell>1234</spell>\n\nHow can I help you today?","I love to count 1234\n\nHow can I help you today?",None,["I","love","to","count","1234.","How","can","I","help","you","today?"]),
      ("body pump","BODYPUMP",None,["body","pump"]),
      ("body-pump","BODYPUMP",None,["body","-","pump"]),
      ("a------ b","a b","a b",["a","-","-","-","-","-","-","b"]),
      ("Yeah, I can do that.","Yeah, I can do that.","Yeah, I can do that.",["Yeah",", I",",","can","do","that",".","extra"]),
      ("Comment ça va ?","Comment ça va ?","Comment ça va ?",["Comment","ça","va","?"]),
      ("one two three four five six","one two three four five six",None,["three","five","six"]),
      ("<card>$42</card>","$42","<card>$42</card>",["$42","card"]),
      ("don’t “café” – İstanbul","don’t “café” – İstanbul",None,["don't",'"cafe"',"-","istanbul"]),
      ("你好，我是你的智能","你好，我是你的智能",None,["你好，我是","你的智能"]),
      ("저는 여러분의 AI 어시스턴트입니다.","저는 여러분의 AI 어시스턴트입니다.",None,["저는","여러분의","AI","어시스턴트입니다."]),
      ("<a>one</a> two","<a>one</a> two",None,["<a","one","</a>","two"]),
      ("I love you <3 always","I love you <3 always",None,["I","love","you","<3","always"]),
      ("<>x<a >y</a>","<>xy",None,["<>","x","y"]),
      ("Ａ Ⅰ ʼ é é 가가","Ａ Ⅰ ʼ é é 가가",None,["ａ","Ⅰ","ʼ","e","é","가","가"]),
    ]
    for i,(tts,original,llm,words) in enumerate(controls):
        steps=[]
        for word in words:steps.extend([["belongs",word],["advance",word]])
        steps.extend([["advance",""],["reset",""],["belongs",words[-1]]])
        out.append(dict(name="contract-"+str(i),tts=tts,original=original,llm=llm,steps=steps))
    strings=[""," ","a","b","a a","a b","b a","a a a"," a","a "," a b ","a\tb","a\u001cb","a <b>b</b>","<a>","<>","<"]
    for i,a in enumerate(strings):
        for j,b in enumerate(strings):
            steps=[["belongs","a"],["advance","a"],["advance","b"],["advance","a b"],["reset",""],["advance",b]]
            out.append(dict(name=f"repeated-{i}-{j}",tts=b,original=a,steps=steps))
    rng=random.Random(0x5345474d454e54)
    tokens=["a","b","a","café","cafe","É","two","$42","42","Ⅰ","ⅰ","가","你好","ʼ","-","?","😊"]
    spaces=[" "," ","\t","\n","\u001c","\u00a0",""]
    for i in range(384):
        a="".join(rng.choice(tokens)+rng.choice(spaces) for _ in range(rng.randrange(1,10)))
        b=a if i%3==0 else "".join(rng.choice(tokens)+rng.choice(spaces) for _ in range(rng.randrange(1,10)))
        if i%7==0:b="<voice>"+b+"</voice>"
        words=[rng.choice(tokens) for _ in range(5)]+[b,""]
        steps=[]
        for word in words:steps.extend([["belongs",word],["advance",word]])
        steps.extend([["reset",""],["advance",b]])
        out.append(dict(name="random-"+str(i),tts=b,original=a,llm=a if i%2 else None,steps=steps))
    for axis,values in [(0,[0,1,2,7]),(1,[0,1,2,3,7]),(2,[0,1,2,3]),(3,[0,1,2,5]),(4,[0,1,2,3,8,15,16,32]),(5,[0,1,2,3])]:
        for value in values:
            limits=list(DEFAULT);limits[axis]=value
            out.append(dict(name=f"limit-{axis}-{value}",tts="a b a b",original="a x a b",limits=limits,
                steps=[["advance","a"],["belongs","b"],["advance","123456"],["reset",""]]))
    good=[dict(original="$42",tts="forty two",start=0,end=3),dict(original="!",tts="!",start=3,end=4)]
    out.append(dict(name="explicit-transform",tts="forty two!",original="$42!",llm="<b>$42!</b>",
        segments=good,steps=[["advance","forty"],["advance","two"],["advance","!"],["reset",""]]))
    for field,value in [("original","$43"),("tts","thirty"),("start",1),("end",4)]:
        bad=[dict(s) for s in good];bad[0][field]=value
        out.append(dict(name="explicit-invalid-"+field,tts="forty two!",original="$42!",segments=bad,steps=[]))
    out.extend([
      dict(name="unaligned",tts="hello",original="hello",llm="secret",steps=[]),
      dict(name="explicit-empty",tts="",original="",segments=[],steps=[["advance","x"],["reset",""]]),
      dict(name="explicit-empty-spans",tts="a",original="a",segments=[
        dict(original="",tts="",start=0,end=0),dict(original="a",tts="a",start=0,end=1),
        dict(original="",tts="",start=1,end=1)],steps=[["belongs","a"],["advance","a"],["advance","b"]]),
    ])
    out.extend([
      dict(name="profile-text-65536",tts="a"*65536,original="a"*65536,steps=[["belongs","a"*4096],["advance","a"*4096],["reset",""]]),
      dict(name="profile-unclosed-markup",tts="<"*65536,original="<"*65536,steps=[["belongs","<"],["reset",""]]),
      dict(name="profile-unicode-bytes",tts="😊"*16384,original="😊"*16384,steps=[["advance","😊"*1024],["reset",""]]),
      dict(name="profile-4096-empty-segments",tts="",original="",segments=[
        dict(original="",tts="",start=0,end=0) for _ in range(4096)],
        steps=[["belongs","x"],["advance","x"],["reset",""]]),
    ])
    for axis,value in [(0,65537),(1,4097),(2,4097),(3,4097),(4,4000001),(5,4097)]:
        limits=list(DEFAULT);limits[axis]=value
        out.append(dict(name=f"profile-limit-{axis}",tts="",original="",limits=limits,steps=[]))
    out.append(dict(name="profile-explicit-reference-work",tts="x",original="x",segments=[
        dict(original="a"*65536,tts="a"*65536,start=0,end=65536),
        dict(original="x",tts="x",start=65536,end=65537)],steps=[]))
    return out
