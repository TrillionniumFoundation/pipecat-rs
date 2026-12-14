"""Deterministic raw binary64 add controls; expected results come from hardware."""
from __future__ import annotations
import math
import random
import struct
SIGN=1<<63
FRAC=(1<<52)-1
INF=0x7ff0000000000000
QNAN=0x7ff8000000000000
def bits(x):return struct.unpack("<Q",struct.pack("<d",x))[0]
def number(x):return struct.unpack("<d",struct.pack("<Q",x))[0]
def canonical(x):return QNAN if x&INF==INF and x&FRAC else x
def sign_orders(a,b):
    for sa in (0,SIGN):
        for sb in (0,SIGN):
            yield a|sa,b|sb
            yield b|sb,a|sa

def special_pairs():
    values=[0,1,2,3,1<<51,FRAC-1,FRAC,1<<52,(1<<52)+1,(1<<52)+2,
        0x3fefffffffffffff,0x3ff0000000000000,0x3ff0000000000001,
        0x7fdfffffffffffff,0x7fe0000000000000,0x7feffffffffffffe,
        0x7fefffffffffffff,INF,INF+1,INF+2,INF+(1<<51),INF+(1<<51)+123,INF+FRAC]
    values=[value|sign for value in values for sign in (0,SIGN)]
    for a in values:
        for b in values:yield a,b

def all_exponent_pairs():
    fractions=(0,1,3,1<<51,FRAC-1,FRAC)
    for exponent in range(2048):
        for fraction in fractions:
            magnitude=(exponent<<52)|fraction
            for sign in (0,SIGN):
                a=magnitude|sign
                partners=[0,SIGN,a,a^SIGN,1,SIGN|1,FRAC,SIGN|FRAC,
                          ((magnitude+1)&(SIGN-1))|sign,
                          (max(0,magnitude-1))|sign,
                          ((magnitude+1)&(SIGN-1))|(sign^SIGN),
                          (max(0,magnitude-1))|(sign^SIGN)]
                for b in partners:yield a,b

def alignment_pairs():
    distances=(0,1,2,3,4,31,32,51,52,53,54,55,56,63,64,65,127,1023,2045)
    for exponent in range(1,2047):
        for distance in distances:
            other=exponent-distance
            if other<1:continue
            for first,last in ((0,0),(0,FRAC),(FRAC,0),(1,FRAC-1),(FRAC,FRAC)):
                yield from sign_orders((exponent<<52)|first,(other<<52)|last)

def cancellation_pairs():
    for exponent in range(1,2047):
        top=(exponent<<52)|FRAC
        for depth in range(52):
            bottom=(exponent<<52)|(FRAC-(1<<depth))
            for sign in (0,SIGN):
                yield top|sign,bottom|(sign^SIGN)
                yield bottom|(sign^SIGN),top|sign
        if exponent>1:
            below=((exponent-1)<<52)|FRAC
            for fraction in (0,1,2,3):
                above=(exponent<<52)|fraction
                for sign in (0,SIGN):
                    yield above|sign,below|(sign^SIGN)
                    yield below|(sign^SIGN),above|sign

def power_two(exponent):
    if exponent>=-1022:return (exponent+1023)<<52
    if exponent>=-1074:return 1<<(exponent+1074)
    raise ValueError("power not representable")

def rounding_pairs():
    for exponent in range(2,2047):
        half=power_two(exponent-1076)
        for fraction in (0,1,2,FRAC-1,FRAC):
            a=(exponent<<52)|fraction
            for b in (half-1,half,half+1):
                yield from sign_orders(a,b)

def random_pairs(count=750000,seed=0xADDFA57):
    rng=random.Random(seed)
    for index in range(count):
        if index%3==0:
            yield rng.getrandbits(64),rng.getrandbits(64)
        elif index%3==1:
            exponent=rng.randrange(1,2047)
            other=max(1,min(2046,exponent+rng.randrange(-65,66)))
            yield (rng.getrandbits(1)<<63)|(exponent<<52)|rng.getrandbits(52), (rng.getrandbits(1)<<63)|(other<<52)|rng.getrandbits(52)
        else:
            magnitude=(rng.randrange(1,2047)<<52)|rng.getrandbits(52)
            other=max(1<<52,min(0x7fefffffffffffff,magnitude+rng.randrange(-4096,4097)))
            sign=rng.getrandbits(1)<<63
            yield magnitude|sign,other|(sign^SIGN)

def audio_chains():
    rng=random.Random(0xA0D10ADD)
    for width in (1,7,35,71,257,4097):
        for trial in range(32):
            terms=[]
            for index in range(width):
                weight=math.sin((index+trial*3)*0.731)/(1+(index%67))
                sample=rng.randrange(-32768,32768)
                terms.append(bits(weight*sample))
            yield SIGN if trial%2 else 0,terms
    # Near-total cancellation and small residuals across realistic coefficient scales.
    for trial in range(64):
        terms=[]
        for index in range(129):
            value=math.ldexp(rng.random()+0.5,rng.randrange(-35,16))
            terms.extend((bits(value),bits(-value),bits(math.ldexp(1.0,-45-(index%8)))))
        yield 0,terms
