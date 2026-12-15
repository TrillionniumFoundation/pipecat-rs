from __future__ import annotations
# Typed authoring input only. Runtime state operations are emitted as HIA.

def structure(b:readbuf)->u64:
    if length(b)<32:
        return E_BANK
    if getr(b,0)!=BANK_MAGIC or getr(b,24)!=1:
        return E_BANK
    used=getr(b,8)
    count=getr(b,16)
    if used<32 or used>length(b) or used>1048576:
        return E_BANK
    if count>(used-32)//576:
        return E_BANK
    at=32
    i=0
    previous=0
    while i<count:
        if at>used or used-at<32:
            return E_BANK
        key=getr(b,at)
        if i>0 and key<=previous:
            return E_BANK
        tl=getr(b,at+8)
        ml=getr(b,at+16)
        mf=getr(b,at+24)
        if tl<256 or tl>TRACKER_BYTES or ml<288 or ml>mf or mf>MAP_BYTES:
            return E_BANK
        begin=at+32
        if tl>used-begin:
            return E_BANK
        mb=begin+tl
        if ml>used-mb:
            return E_BANK
        if getr(b,begin)!=TRACKER_MAGIC or getr(b,begin+8)!=tl:
            return E_BANK
        if getr(b,mb)!=MAP_MAGIC or getr(b,mb+8)!=mf:
            return E_BANK
        off=getr(b,mb+256)
        overflow=getr(b,mb+224)
        if off<288 or off>ml or overflow>ml-off:
            return E_BANK
        if off+overflow!=ml:
            return E_BANK
        at=mb+ml
        previous=key
        i=i+1
    if at!=used:
        return E_BANK
    return 0

def locate(b:readbuf,key:u64)->u64:
    used=getr(b,8)
    at=32
    while at<used:
        if getr(b,at)>=key:
            return at
        at=at+32+getr(b,at+8)+getr(b,at+16)
    return used

def restore(b:readbuf,at:u64,t:mutbuf,m:mutbuf)->u64:
    tl=getr(b,at+8)
    ml=getr(b,at+16)
    mf=getr(b,at+24)
    fill_range(t,0,TRACKER_BYTES,0)
    fill_range(m,0,mf,0)
    copy_range(t,b,0,at+32,tl)
    copy_range(m,b,0,at+32+tl,ml)
    return 0

def check(b:readbuf,t:mutbuf,m:mutbuf)->u64:
    used=getr(b,8)
    at=32
    while at<used:
        status=restore_valid(b,at,t,m)
        if status!=0:
            return E_PAIR
        at=at+32+getr(b,at+8)+getr(b,at+16)
    return 0

def pair(t:readbuf,m:readbuf)->u64:
    if tracker_valid(t,m)!=0:
        return E_PAIR
    i=getr(t,8)
    while i<TRACKER_BYTES:
        if byte(t,i)!=0:
            return E_PAIR
        i=i+1
    i=getr(m,256)+getr(m,224)
    end=getr(m,8)
    while i<end:
        if byte(m,i)!=0:
            return E_PAIR
        i=i+1
    return 0

def put_record(b:mutbuf,key:u64,t:readbuf,m:readbuf,at:u64)->u64:
    used=getm(b,8)
    count=getm(b,16)
    old=0
    if at<used and getm(b,at)==key:
        old=32+getm(b,at+8)+getm(b,at+16)
    tl=getr(t,8)
    mf=getr(m,8)
    ml=getr(m,256)+getr(m,224)
    new=32+tl+ml
    need=used-old+new
    if need>1048576:
        return E_PROFILE
    if need>length(b):
        return E_SMALL
    move_within(b,at+new,at+old,used-at-old)
    put(b,at,key)
    put(b,at+8,tl)
    put(b,at+16,ml)
    put(b,at+24,mf)
    copy_range(b,t,at+32,0,tl)
    copy_range(b,m,at+32+tl,0,ml)
    if need<used:
        fill_range(b,need,used-need,0)
    if old==0:
        count=count+1
    put(b,8,need)
    put(b,16,count)
    return 0

def unpack_record(b:readbuf,key:u64,t:mutbuf,m:mutbuf,at:u64)->u64:
    if at==getr(b,8) or getr(b,at)!=key:
        return E_MISSING
    if length(t)<TRACKER_BYTES or length(m)<getr(b,at+24):
        return E_SMALL
    return restore(b,at,t,m)

def remove_record(b:mutbuf,key:u64,at:u64)->u64:
    used=getm(b,8)
    if at==used or getm(b,at)!=key:
        return E_MISSING
    old=32+getm(b,at+8)+getm(b,at+16)
    move_within(b,at,at+old,used-at-old)
    fill_range(b,used-old,old,0)
    put(b,8,used-old)
    put(b,16,getm(b,16)-1)
    return 0

def initialize(b:mutbuf)->u64:
    if length(b)<32:
        return E_SMALL
    put(b,0,BANK_MAGIC)
    put(b,8,32)
    put(b,16,0)
    put(b,24,1)
    return 0

def erase(b:mutbuf)->u64:
    fill_range(b,0,getm(b,8),0)
    return 0
