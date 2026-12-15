from __future__ import annotations
# Authoring-only input. Every conversion and state transition executes in HIA.

def span_valid(e:readbuf,p:readbuf,at:u64,used:u64,present:u64)->u64:
    off=getr(e,at)
    size=getr(e,at+8)
    if present==0:
        if off!=0 or size!=0:
            return E_INPUT
        return 0
    if off>used or size>used-off:
        return E_INPUT
    if utf8(p,off,off+size)!=0:
        return E_INPUT
    return 0

def event_valid(e:readbuf,p:readbuf,r:u64,used:u64)->u64:
    kind=getr(e,r)
    if kind>5:
        return E_INPUT
    mask=MASK_UNMATCHED
    if kind==0:
        mask=MASK_PROMOTED
    if kind==1 or kind==2:
        mask=MASK_WORD
    if kind==3:
        mask=MASK_PROGRESS
    if kind==4:
        mask=MASK_SKIPPED
    i=0
    while i<48:
        value=getr(e,r+i*8)
        if ((mask >> i) & 1)==0 and value!=0:
            return E_INPUT
        if ((BOOL_MASK >> i) & 1)!=0 and value>1:
            return E_INPUT
        i=i+1
    if getr(e,r+32)!=choose(kind==5,0,1) or getr(e,r+120)>3:
        return E_INPUT
    if getr(e,r+80)==0 and getr(e,r+88)!=0:
        return E_INPUT
    if getr(e,r+168)==0 and (getr(e,r+176)!=0 or getr(e,r+184)!=0):
        return E_INPUT
    if getr(e,r+192)==0 and getr(e,r+200)!=0:
        return E_INPUT
    if (kind==1 or kind==2 or kind==3 or kind==5) and getr(e,r+192)!=1:
        return E_INPUT
    if kind==0 and (getr(e,r+336)!=1 or getr(e,r+344)!=1):
        return E_INPUT
    if kind==4 and getr(e,r+344)!=1:
        return E_INPUT
    if kind==5 and getr(e,r+336)!=1:
        return E_INPUT
    i=0
    while i<8:
        present=1
        if i==0:
            present=getr(e,r+336)
        if i==1:
            present=choose(kind==0 or kind==3 or kind==4,1,0)
        if i==2:
            present=getr(e,r+344)
        if i==3:
            present=getr(e,r+352)
        if i==4 or i==5:
            present=choose(kind==3,1,0)
        if i==6:
            present=getr(e,r+360)
        status=span_valid(e,p,r+208+i*16,used,present)
        if status!=0:
            return status
        i=i+1
    return 0

def events_valid(e:readbuf,p:readbuf)->u64:
    if length(e)<64:
        return E_INPUT
    if getr(e,0)!=EVENT_MAGIC or getr(e,24)!=384 or getr(e,40)!=1 or getr(e,48)!=0 or getr(e,56)!=0:
        return E_INPUT
    count=getr(e,16)
    if count>(1048576-64)//384:
        return E_PROFILE
    if getr(e,8)!=64+count*384 or getr(e,8)>length(e):
        return E_INPUT
    used=getr(e,32)
    if used>length(p) or used>1048576:
        return E_INPUT
    i=0
    while i<count:
        status=event_valid(e,p,64+i*384,used)
        if status!=0:
            return status
        i=i+1
    return 0

def compare_key(s:readbuf,a:u64,b:u64)->u64:
    i=0
    while i<24:
        x=getr(s,a+i)
        y=getr(s,b+i)
        if x!=y:
            return choose(x<y,1,2)
        i=i+8
    return 0

def state_shape(s:readbuf)->u64:
    if length(s)<128:
        return E_STATE
    if getr(s,0)!=MAPPER_MAGIC or getr(s,16)!=1:
        return E_STATE
    used=getr(s,8)
    count=getr(s,88)
    size=getr(s,72)
    if used>length(s) or used>1048576 or size==0 or size>1024 or getr(s,64)!=128:
        return E_STATE
    base=(128+size+7) & 18446744073709551608
    if getr(s,80)!=base or getr(s,48)==0 or count>getr(s,48) or getr(s,56)>1:
        return E_STATE
    if count>(1048576-base)//40 or used!=base+count*40:
        return E_STATE
    if getr(s,96)!=0 or getr(s,104)!=0 or getr(s,112)!=0 or getr(s,120)!=0:
        return E_STATE
    if utf8(s,128,128+size)!=0:
        return E_STATE
    i=0
    while i<count:
        at=base+i*40
        if getr(s,at+32)>1:
            return E_STATE
        if i>0 and compare_key(s,at-40,at)!=1:
            return E_STATE
        i=i+1
    return 0

def state_valid(s:readbuf,d:readbuf)->u64:
    if identity_valid(d)!=0 or state_shape(s)!=0:
        return E_STATE
    if getr(s,24)>=getr(d,24):
        return E_STATE
    return 0

def initialize(d:readbuf,owner:u64,generation:u64,serial:u64,append:u64,anchors:u64,name:readbuf,s:mutbuf)->u64:
    if identity_valid(d)!=0 or owner>=getr(d,24):
        return E_STATE
    if append>1 or utf8(name,0,length(name))!=0:
        return E_INPUT
    size=length(name)
    if size==0 or size>1024 or anchors==0:
        return E_LIMITS
    used=(128+size+7) & 18446744073709551608
    if length(s)<used:
        return E_SMALL
    fill_range(s,0,used,0)
    put(s,0,MAPPER_MAGIC)
    put(s,8,used)
    put(s,16,1)
    put(s,24,owner)
    put(s,32,generation)
    put(s,40,serial)
    put(s,48,anchors)
    put(s,56,append)
    put(s,64,128)
    put(s,72,size)
    put(s,80,used)
    copy_range(s,name,128,0,size)
    return 0

def retire_impl(s:mutbuf)->u64:
    base=getm(s,80)
    fill_range(s,base,getm(s,8)-base,0)
    put(s,8,base)
    put(s,88,0)
    return 0

def anchor_same(s:mutbuf,at:u64,owner:u64,generation:u64,serial:u64)->u64:
    if at>=getm(s,8):
        return 0
    return choose(getm(s,at)==owner and getm(s,at+8)==generation and getm(s,at+16)==serial,1,0)

def anchor_find(s:mutbuf,owner:u64,generation:u64,serial:u64)->u64:
    at=getm(s,80)
    used=getm(s,8)
    while at<used:
        x=getm(s,at)
        y=getm(s,at+8)
        z=getm(s,at+16)
        if x>owner or (x==owner and (y>generation or (y==generation and z>=serial))):
            return at
        at=at+40
    return at

def anchor_remove(s:mutbuf,at:u64)->u64:
    used=getm(s,8)
    move_within(s,at,at+40,used-at-40)
    fill_range(s,used-40,40,0)
    put(s,8,used-40)
    put(s,88,getm(s,88)-1)
    return 0

def anchor_insert(s:mutbuf,e:readbuf,r:u64,identity:u64)->u64:
    owner=getr(e,r+40)
    generation=getr(e,r+48)
    serial=getr(e,r+56)
    at=anchor_find(s,owner,generation,serial)
    if anchor_same(s,at,owner,generation,serial)!=0:
        put(s,at+24,identity)
        return E_SEGMENT
    used=getm(s,8)
    if used>1048576-40:
        return E_PROFILE
    if length(s)<used+40:
        return E_SMALL
    move_within(s,at+40,at,used-at)
    copy_range(s,e,at,r+40,24)
    put(s,at+24,identity)
    put(s,at+32,0)
    put(s,8,used+40)
    put(s,88,getm(s,88)+1)
    return 0

def retire_pending(s:mutbuf,w:mutbuf)->u64:
    if getm(w,40)!=0:
        owner=getm(w,48)
        generation=getm(w,56)
        serial=getm(w,64)
        at=anchor_find(s,owner,generation,serial)
        if anchor_same(s,at,owner,generation,serial)==0:
            return E_INTERNAL
        anchor_remove(s,at)
        put(w,40,0)
    return 0

def prefix_size(kind:u64)->u64:
    if kind==0:
        return PREFIX_AGGREGATE
    if kind==1:
        return PREFIX_WORD
    if kind==2:
        return PREFIX_PROGRESS
    return PREFIX_DIAGNOSTIC

def decimal_size(value:u64)->u64:
    size=1
    while value>=10:
        value=value//10
        size=size+1
    return size

def decimal_write(p:mutbuf,at:u64,value:u64,size:u64)->u64:
    while size>0:
        size=size-1
        store(p,at+size,48+value%10)
        value=value//10
    return 0

def span_copy(f:mutbuf,at:u64,e:readbuf,source:u64)->u64:
    put(f,at,getr(e,source))
    put(f,at+8,getr(e,source+8))
    return 0

def begin_frame(s:mutbuf,d:mutbuf,e:readbuf,r:u64,f:mutbuf,p:mutbuf,w:mutbuf,kind:u64)->u64:
    count=getm(w,0)
    if count>=(1048576-64)//320:
        return E_PROFILE
    at=64+count*320
    if length(f)<at+320:
        return E_SMALL
    ordinal=getm(d,40+kind*8)
    digits=decimal_size(ordinal)
    namesize=prefix_size(kind)+digits
    contextsize=0
    if getm(w,32)==0:
        contextsize=getm(s,72)
    old=getm(w,8)
    needed=old+contextsize+namesize+choose(kind==1,4,0)
    if needed>1048576:
        return E_PROFILE
    if needed>length(p):
        return E_SMALL
    if getm(w,32)==0:
        copy_context(s,p,old)
        put(w,16,old)
        put(w,24,contextsize)
        put(w,32,1)
    nameat=old+contextsize
    next_name(d,kind)
    identity=next_frame(d)
    name_prefix(p,nameat,kind)
    decimal_write(p,nameat+prefix_size(kind),ordinal,digits)
    fill_range(f,at,320,0)
    put(f,at,kind)
    put(f,at+8,identity)
    put(f,at+16,ordinal)
    put(f,at+24,getr(e,r+64))
    put(f,at+32,3)
    put(f,at+192,nameat)
    put(f,at+200,namesize)
    put(f,at+256,getm(w,16))
    put(f,at+264,getm(w,24))
    if kind==1:
        wordat=nameat+namesize
        store(p,wordat,119)
        store(p,wordat+1,111)
        store(p,wordat+2,114)
        store(p,wordat+3,100)
        put(f,at+240,wordat)
        put(f,at+248,4)
    put(w,0,count+1)
    put(w,8,needed)
    put(w,80,at)
    return 0

def aggregate_frame(s:mutbuf,d:mutbuf,e:readbuf,r:u64,f:mutbuf,p:mutbuf,w:mutbuf)->u64:
    promoted=getr(e,r)==0
    if promoted and getm(s,88)>=getm(s,48):
        return E_ANCHORS
    status=begin_frame(s,d,e,r,f,p,w,0)
    if status!=0:
        return status
    at=getm(w,80)
    span_copy(f,at+208,e,r+224)
    span_copy(f,at+224,e,r+240)
    span_copy(f,at+240,e,r+320)
    put(f,at+136,getr(e,r+96))
    put(f,at+168,1)
    if promoted:
        put(f,at+160,1)
        return anchor_insert(s,e,r,getm(f,at+8))
    put(f,at+128,getm(s,56))
    put(f,at+144,1)
    put(f,at+152,1)
    put(f,at+176,getr(e,r+360))
    span_copy(f,at+304,e,r+304)
    return 0

def diagnostic_fields(e:readbuf,r:u64,f:mutbuf,at:u64)->u64:
    span_copy(f,at+208,e,r+208)
    put(f,at+72,getr(e,r+72))
    return 0

def word_frame(s:mutbuf,d:mutbuf,e:readbuf,r:u64,f:mutbuf,p:mutbuf,w:mutbuf)->u64:
    owner=getr(e,r+40)
    generation=getr(e,r+48)
    serial=getr(e,r+56)
    anchor=anchor_find(s,owner,generation,serial)
    if anchor_same(s,anchor,owner,generation,serial)==0:
        return E_SEGMENT
    if getr(e,r+128)!=0:
        put(w,40,1)
        put(w,48,owner)
        put(w,56,generation)
        put(w,64,serial)
    kind=choose(getr(e,r+120)==0,1,3)
    status=begin_frame(s,d,e,r,f,p,w,kind)
    if status!=0:
        return status
    at=getm(w,80)
    put(f,at+40,1)
    put(f,at+48,getm(s,anchor+24))
    span_copy(f,at+208,e,r+208)
    span_copy(f,at+224,e,r+240)
    put(f,at+168,getr(e,r+344))
    if kind==3:
        diagnostic_fields(e,r,f,at)
        put(f,at+80,choose(getr(e,r+120)==1,2,0))
        put(f,at+88,1)
        put(f,at+96,getr(e,r+152))
        put(f,at+104,getr(e,r+168))
        put(f,at+112,getr(e,r+176))
        put(f,at+120,getr(e,r+184))
        return 0
    append=choose(getm(s,56)!=0 and getr(e,r+104)!=0 and getr(e,r+136)==0,1,0)
    continuation=0
    if append!=0 and getr(e,r+344)!=0 and getr(e,r+248)!=0:
        continuation=getm(s,anchor+32)
        put(s,anchor+32,1)
    put(f,at+128,append)
    spaces=choose(getr(e,r+112)!=0 or getr(e,r+96)!=0 or continuation!=0,1,0)
    put(f,at+136,spaces)
    put(f,at+160,1)
    put(f,at+184,1)
    if getr(e,r+80)!=0:
        put(f,at+56,1)
        put(f,at+64,f64_div(f64_u64(getr(e,r+88)),4741671816366391296))
    return 0

def progress_frame(s:mutbuf,d:mutbuf,e:readbuf,r:u64,f:mutbuf,p:mutbuf,w:mutbuf)->u64:
    if getr(e,r+120)!=0:
        return 0
    owner=getr(e,r+40)
    generation=getr(e,r+48)
    serial=getr(e,r+56)
    anchor=anchor_find(s,owner,generation,serial)
    if anchor_same(s,anchor,owner,generation,serial)==0:
        return E_SEGMENT
    status=begin_frame(s,d,e,r,f,p,w,2)
    if status!=0:
        return status
    at=getm(w,80)
    put(f,at+40,1)
    put(f,at+48,getm(s,anchor+24))
    span_copy(f,at+208,e,r+224)
    span_copy(f,at+240,e,r+320)
    span_copy(f,at+272,e,r+272)
    span_copy(f,at+288,e,r+288)
    return 0

def unmatched_frame(s:mutbuf,d:mutbuf,e:readbuf,r:u64,f:mutbuf,p:mutbuf,w:mutbuf)->u64:
    status=begin_frame(s,d,e,r,f,p,w,3)
    if status!=0:
        return status
    at=getm(w,80)
    diagnostic_fields(e,r,f,at)
    put(f,at+80,1)
    return 0

def event_frame(s:mutbuf,d:mutbuf,e:readbuf,r:u64,f:mutbuf,p:mutbuf,w:mutbuf)->u64:
    if getr(e,r+8)!=getm(s,24) or getr(e,r+16)!=getm(s,32) or getr(e,r+24)!=getm(s,40):
        return E_CONTEXT
    kind=getr(e,r)
    keep=False
    if kind==3 and getm(w,40)!=0:
        keep=getr(e,r+40)==getm(w,48) and getr(e,r+48)==getm(w,56) and getr(e,r+56)==getm(w,64)
    if not keep:
        status=retire_pending(s,w)
        if status!=0:
            return status
    if kind==0 or kind==4:
        return aggregate_frame(s,d,e,r,f,p,w)
    if kind==1 or kind==2:
        return word_frame(s,d,e,r,f,p,w)
    if kind==3:
        return progress_frame(s,d,e,r,f,p,w)
    return unmatched_frame(s,d,e,r,f,p,w)

def run_impl(s:mutbuf,d:mutbuf,e:readbuf,input:readbuf,f:mutbuf,p:mutbuf,w:mutbuf)->u64:
    if length(w)<256 or length(f)<64 or length(p)<getr(e,32):
        return E_SMALL
    fill_range(w,0,256,0)
    fill_range(f,0,64,0)
    copy_range(p,input,0,0,getr(e,32))
    put(w,8,getr(e,32))
    i=0
    count=getr(e,16)
    while i<count:
        status=event_frame(s,d,e,64+i*384,f,p,w)
        if status!=0:
            return status
        i=i+1
    status=retire_pending(s,w)
    if status!=0:
        return status
    put(f,0,FRAME_MAGIC)
    put(f,8,64+getm(w,0)*320)
    put(f,16,getm(w,0))
    put(f,24,320)
    put(f,32,getm(w,8))
    put(f,40,getr(e,32))
    put(f,48,1)
    return 0

def publish_state(s:mutbuf,d:mutbuf,ss:readbuf,dd:readbuf)->u64:
    old=getm(s,8)
    used=getr(ss,8)
    copy_range(s,ss,0,0,used)
    if used<old:
        fill_range(s,used,old-used,0)
    copy_range(d,dd,0,0,80)
    return 0
