"""Deterministic input definitions; no matching or normalization implementation."""
from __future__ import annotations
import random

MAX = (1 << 64)-1

def cases():
    fixed = [
        "", "abc XYZ 0123", "hello!?", "hello!? ", "!?…‽", "$+^=", "_", "ʼ", "‘’ʼ“”–—",
        "é e\u0301 e\u0323\u0301 é\u0323", "\u0301É\u0301", "ÀÁÂÃÄÅàáâãäå",
        "İIıi ẞß Σςσ", "KÅΩ ﬁﬂﬃﬄ", "ǺḈấộǅǄǆ", "가각각", "神神豈豈",
        "آأإ أ כשׁש", "क़क़ य़य़", "ἌἍᾈῼ ᾀ", "ⅠⅡⅣⅫⅯ ⅰⅱⅳⅻⅿ",
        "²³¼⅔١۲४二㊉", "𝒜𝓐𝔄𝕬", "\0A\0!?", "\u200b!\ufeff", "a\u200d!b",
        "a\u001c?!b", "<x>abc</x>", "a<>b", "<>", "a<unterminated",
        "<<>", "<<>>", "a<\n>z", "a<b<c>d>e", "<><a>x</a><>",
        "x<bad <a>z", "x>y<z", "a<中文💡>é</中文💡>b", "<x>Ⅰ</x>Ⅱ",
        "a<😀>b", "<😀", "a<>!? b", "!?<x>abc", "!?abc", "!? abc", "!?\u001fabc",
        "<tag>word</tag>?! next", "text<mark", "A<><B", "<\0>A", "a<<>!<z>0",
        "𐐀𐐨𞤀𞤢", "ȺȾⱥⱦ", "a\U00011f02\U0001e4d0\U00031350!",
        "\U0010ffff\uFFFF\uFDD0", "A\u1c89\u1c8aB",
    ]
    whitespace = list(range(9,14))+list(range(28,33))+[133,160,5760]+list(range(8192,8203))+[8232,8233,8239,8287,12288]
    fixed += ["a!"+chr(cp)+"?b" for cp in whitespace]
    result=[]
    def append(label,text,short=False):
        length=len(text)
        starts=sorted({0,1,2,3,length//2,max(0,length-1),length,length+1,MAX})
        amounts=sorted({0,1,2,3,length,length+1,MAX})
        cursors=[[start,n] for start in starts for n in amounts]
        if short:cursors=[[0,0],[0,1],[0,MAX],[length//2,2],[length+1,MAX],[MAX,0]]
        result.append(dict(label=label,text=text,cursors=cursors))
    for i,text in enumerate(fixed):append("fixed-"+str(i),text)
    rng=random.Random(0xA1A09F15)
    choices=list("Ab09<>?! _'\"-")+list("éÉİıΣςⅠⅡʼ“—")+["\u0301","\u001c","\0","😀","中","가"]
    for i in range(128):
        text=[]
        for _ in range(rng.randrange(49)):
            if rng.randrange(4):
                text.append(rng.choice(choices))
            else:
                cp=rng.randrange(0x110000)
                if not 0xd800<=cp<=0xdfff:text.append(chr(cp))
        append("random-"+str(i),"".join(text))
    append("unclosed-angle-run","<"*512+"A",True)
    append("many-complete-tags","<é>"*256+"word",True)
    append("nested-openers","<"*257+">z",True)
    return result

def unicode_batches():
    """One complete ordered traversal of valid scalars, in bounded UTF-8 blocks."""
    for start in range(0,0x110000,2048):
        text="".join(chr(cp) for cp in range(start,min(start+2048,0x110000))
                     if not 0xd800<=cp<=0xdfff)
        if text:yield start,text

def definitions_digest():
    import hashlib,json
    return hashlib.sha256(json.dumps(cases(),sort_keys=True,ensure_ascii=True,
                                     separators=(",",":")).encode()).hexdigest()
