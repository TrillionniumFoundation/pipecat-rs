from __future__ import annotations
# Authoring input only; shared counters execute in emitted HIA.

def getr(p:readbuf,i:u64)->u64:
    value=0
    j=0
    while j<8:
        value=value | (byte(p,i+j) << (j*8))
        j=j+1
    return value

def getm(p:mutbuf,i:u64)->u64:
    value=0
    j=0
    while j<8:
        value=value | (byte(p,i+j) << (j*8))
        j=j+1
    return value

def put(p:mutbuf,i:u64,value:u64)->u64:
    j=0
    while j<8:
        store(p,i+j,(value >> (j*8)) & 255)
        j=j+1
    return 0

def valid(p:readbuf)->u64:
    if length(p)<80:
        return E_STATE
    if getr(p,0)!=IDENTITY_MAGIC or getr(p,8)!=1 or getr(p,16)!=80 or getr(p,72)!=0:
        return E_STATE
    return 0

def initialize(p:mutbuf)->u64:
    if length(p)<80:
        return E_SMALL
    if getm(p,0)==IDENTITY_MAGIC and getm(p,8)==1 and getm(p,16)==80:
        return E_STATE
    fill_range(p,0,80,0)
    put(p,0,IDENTITY_MAGIC)
    put(p,8,1)
    put(p,16,80)
    put(p,32,1)
    return 0

def issue_context(p:mutbuf,o:mutbuf)->u64:
    owner=getm(p,24)
    if owner==18446744073709551615:
        return E_EXHAUSTED
    if length(o)<8:
        return E_SMALL
    put(o,0,owner)
    put(p,24,owner+1)
    return 0

def next_name(p:mutbuf,kind:u64)->u64:
    at=40+kind*8
    ordinal=getm(p,at)
    put(p,at,ordinal+1)
    return ordinal

def next_frame(p:mutbuf)->u64:
    identity=getm(p,32)
    put(p,32,identity+1)
    return identity
