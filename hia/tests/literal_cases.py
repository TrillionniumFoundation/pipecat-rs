"""Deterministic inputs only; expected literal behavior is observed from original Rust."""
from __future__ import annotations
import itertools
import json
import random
import struct

NONE = 0xffffffff
U64_MAX = (1 << 64) - 1
WHITESPACE = [9,10,11,12,13,32,133,160,5760,*range(8192,8203),8232,8233,8239,8287,12288]
NOT_WHITESPACE = [0,8,14,28,29,30,31,132,161,6158,8203,8204,8205,8231,8234,8288,65279,1114111]

def words(alphabet,limit):
    return ["".join(chars) for n in range(limit+1) for chars in itertools.product(alphabet,repeat=n)]

def longest_cases():
    explicit = [
        ("",[]),("",[""]),("a",["a"]),("aba",["aba"]),("aaa",["aaaa"]),
        ("Hello <sta",["<start>","<stop>"]),("xx💡中",["💡中文","中"]),
        ("e\u0301",["é", "e\u0301x"]),("é",["e\u0301x"]),
        ("xx🦀",["🦀🦀","🦀"]),("x"*256,["x"*256]),
        ("é"*128,["é"*128]),("🦀"*64,["🦀"*64]),
        ("a\0b",["a\0bc","\0bZ"]),("bc",["a","bc","bcd"]),
        ("a"*255,["a"*256]*128),
    ]
    for text,candidates in explicit:
        yield dict(kind="longest",text=text,candidates=candidates)
    small = words("aé🦀",3)
    for text,candidate in itertools.product(small,repeat=2):
        yield dict(kind="longest",text=text,candidates=[candidate])
    rng=random.Random(0x4C495445)
    alphabet="abcé中🦀\u0301\0<>/ \n"
    for i in range(600):
        candidates=["".join(rng.choices(alphabet,k=rng.randrange(14))) for _ in range(rng.randrange(9))]
        text="".join(rng.choices(alphabet,k=rng.randrange(51)))
        if candidates and i%2==0:
            chosen=rng.choice(candidates)
            text += chosen[:rng.randrange(len(chosen)+1)]
        yield dict(kind="longest",text=text,candidates=candidates)

def tag_cases():
    explicit = [
        ("<later>",[("<first>","</first>"),("<later>","</later>")],None,0),
        ("!<later>",[("?","!"),("<later>","</later>")],None,0),
        ("!?<later>",[("?","!"),("<later>","</later>")],None,0),
        ("aaaaa",[("aaa","aa")],None,0),
        ("aaaaa",[("aa","aaa")],None,0),
        ("é🦀中",[("","🦀")],None,0),
        ("é🦀中",[("🦀","")],None,1),
        ("é🦀中",[("","")],None,U64_MAX),
        ("abc",[("","")],0,U64_MAX),
        ("abc",[("x","y")],0,U64_MAX),
        ("<s></s><s>",[("<s>","</s>")],0,0),
        ("é</s>🦀",[("<s>","</s>")],0,1),
        ("é</s>🦀",[("<s>","</s>")],0,5),
        ("x",[],None,U64_MAX),
        ("\0\0x",[("\0","\0x")],None,0),
        ("a"*2048,[("a"*255+"b","a"*256)],None,0),
        ("a"*8192,[("b","a")]*127+[("a","a")],None,0),
    ]
    for text,tags,current,index in explicit:
        yield dict(kind="tags",text=text,tags=tags,current=current,index=index)
    texts=words("aé",4);patterns=words("aé",2)
    for text,start,end in itertools.product(texts,patterns,patterns):
        for current in (None,0):
            for index in sorted(set((0,1,len(text)+2))):
                yield dict(kind="tags",text=text,tags=[(start,end)],current=current,index=index)
    rng=random.Random(0x54414753);alphabet="abé🦀\0<>/ "
    for i in range(600):
        text="".join(rng.choices(alphabet,k=rng.randrange(60)))
        tags=[("".join(rng.choices(alphabet,k=rng.randrange(7))),
               "".join(rng.choices(alphabet,k=rng.randrange(7)))) for _ in range(rng.randrange(1,7))]
        current=None if i%2 else rng.randrange(len(tags))
        index=rng.choice((0,1,len(text)//2,len(text),len(text)+5,U64_MAX))
        yield dict(kind="tags",text=text,tags=tags,current=current,index=index)

def concat_cases():
    variants=["","a"," ","é","\x1c","\u0085","🦀","\u200b"," x ","\n","e\u0301"]
    for left,right,lf,rf in itertools.product(variants,variants,(False,True),(False,True)):
        yield dict(kind="concat",parts=[(left,lf),(right,rf)])
    for texts in itertools.product(("","a"," ","\x1c","é"),repeat=3):
        for flags in itertools.product((False,True),repeat=3):
            yield dict(kind="concat",parts=list(zip(texts,flags)))
    for cp in WHITESPACE+NOT_WHITESPACE:
        c=chr(cp)
        for lf,rf in itertools.product((False,True),repeat=2):
            for pair in ((c+"a", "b"+c),("a"+c,"b"),("a",c+"b"),(c,c)):
                yield dict(kind="concat",parts=[(pair[0],lf),(pair[1],rf)])
    yield dict(kind="concat",parts=[])
    yield dict(kind="concat",parts=[("",False)]*128)
    yield dict(kind="concat",parts=[("é",i%2==0) for i in range(128)])
    rng=random.Random(0x434F4E43)
    alphabet="abcé🦀\u0301\0 \t\n\x1c\x1f\u0085\u00a0\u200b\u3000"
    for _ in range(1000):
        parts=[("".join(rng.choices(alphabet,k=rng.randrange(18))),bool(rng.randrange(2)))
               for _ in range(rng.randrange(13))]
        yield dict(kind="concat",parts=parts)

def stream_cases():
    examples=[
        ("α<s>β</s>γ<s>δ",[("<s>","</s>")]),
        ("<later>text</later>",[("<first>","</first>"),("<later>","</later>")]),
        ("aaaaabaaaa",[("aaa","aa")]),
        ("é🦀中",[("","")]),
        ("é🦀中",[("", "🦀")]),
    ]
    for text,tags in examples:
        for width in (1,2,3,7,len(text)+1):
            prefixes=[text[:i] for i in range(0,len(text),width)]+[text]
            yield dict(tags=tags,prefixes=prefixes)

def pack(row):
    """Marshal valid input strings; unused pool bytes are intentionally not UTF-8."""
    pool=bytearray(b"\xff");records=bytearray()
    def ref(value):
        raw=value.encode("utf-8");pair=(len(pool),len(raw));pool.extend(raw);pool.append(0xfe)
        return pair
    if row["kind"]=="longest":
        for value in row["candidates"]:records.extend(struct.pack("<II",*ref(value)))
    elif row["kind"]=="tags":
        for start,end in row["tags"]:records.extend(struct.pack("<IIII",*ref(start),*ref(end)))
    else:
        for value,flag in row["parts"]:records.extend(struct.pack("<III",*ref(value),int(flag)))
    return bytes(pool),bytes(records)

def canonical(row):
    return json.dumps(row,ensure_ascii=False,sort_keys=True,separators=(",",":")).encode("utf-8")
