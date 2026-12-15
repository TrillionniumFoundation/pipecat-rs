from __future__ import annotations
# Authoring-only typed operations. All lifecycle behavior executes as native HIA.

def span(r:readbuf,begin:u64,size:u64)->u64:
    if begin>length(r) or size>length(r)-begin:
        return E_ARGUMENT
    if size!=0 and begin<REQUEST_BYTES:
        return E_ARGUMENT
    if valid_utf8(r,begin,begin+size)!=0:
        return E_UTF8
    return 0

def packet(r:readbuf,constructor:u64)->u64:
    if length(r)<REQUEST_BYTES or length(r)>MAX_EXTENT:
        return E_ARGUMENT
    if getr(r,0)!=REQUEST_MAGIC or getr(r,8)!=length(r) or getr(r,16)!=1:
        return E_ARGUMENT
    op=getr(r,24)
    if constructor!=0:
        if op!=0 or getr(r,40)!=0 or getr(r,48)!=0 or getr(r,56)!=0:
            return E_ARGUMENT
        i=136
        while i<REQUEST_BYTES:
            if getr(r,i)!=0:
                return E_ARGUMENT
            i=i+8
        return 0
    if op<1 or op>6:
        return E_ARGUMENT
    if getr(r,64)>1 or getr(r,72)>1:
        return E_ARGUMENT
    if op==1:
        if getr(r,32)!=0 or getr(r,40)!=0 or getr(r,48)!=0 or getr(r,56)!=0 or getr(r,72)!=0:
            return E_ARGUMENT
        i=80
    elif op==6:
        i=32
    else:
        if op!=4 and op!=5 and getr(r,56)!=0:
            return E_ARGUMENT
        if op==3 and getr(r,64)!=0:
            return E_ARGUMENT
        if op!=3 and getr(r,72)!=0:
            return E_ARGUMENT
        if op==5:
            i=64
        else:
            rc=span(r,getr(r,80),getr(r,88))
            if rc!=0:
                return rc
            i=96
            if op!=4:
                rc=span(r,getr(r,96),getr(r,104))
                if rc!=0:
                    return rc
                i=112
                if op==2 or getr(r,72)!=0:
                    rc=span(r,getr(r,112),getr(r,120))
                    if rc!=0:
                        return rc
                    i=128
    while i<REQUEST_BYTES:
        if getr(r,i)!=0:
            return E_ARGUMENT
        i=i+8
    return 0

def configuration(r:readbuf)->u64:
    i=64
    while i<128:
        if getr(r,i)==0:
            return E_INVALID_LIMITS
        i=i+8
    return 0

def initialize(r:readbuf,s:mutbuf,owner:u64)->u64:
    fill_range(s,0,STATE_HEADER,0)
    put(s,S_MAGIC,STATE_MAGIC)
    put(s,S_USED,STATE_HEADER)
    put(s,S_VERSION,1)
    put(s,S_OWNER,owner)
    put(s,S_GENERATION,getr(r,32))
    put(s,S_SLOT_START,STATE_HEADER)
    i=0
    while i<9:
        put(s,S_LIMITS+i*8,getr(r,64+i*8))
        i=i+1
    return 0

def effective(index:u64,value:u64)->u64:
    limit=4096
    if index==0:
        limit=65536
    if index==4:
        limit=4000000
    return minimum(value,limit)

def problem(s:readbuf,rc:u64)->u64:
    if rc<2147483648:
        return 0
    if rc>=2147483665 and rc<=2147483669:
        index=rc-2147483665
        value=getr(s,L_TEXT+index*8)
        if value!=effective(index,value):
            return E_PROFILE
    if rc>=2147483664 and rc<=2147483671:
        return rc+6912
    if rc==2147483673:
        return E_STALE_GENERATION
    if rc==2147483674 or rc==2147489541:
        return E_ALLOC
    if rc==2147489540 or rc==2147489542 or rc==2147483650 or rc==2147483651:
        return E_PROFILE
    return E_STATE

def context_place(s:readbuf,serial:u64)->u64:
    at=STATE_HEADER
    end=getr(s,S_SLOT_START)
    while at<end:
        if getr(s,at)>=serial:
            return at
        at=at+16
    return end

def context_check(s:readbuf,r:readbuf)->u64:
    if getr(r,32)!=getr(s,S_OWNER):
        return E_UNKNOWN_CONTEXT
    if getr(r,40)!=getr(s,S_GENERATION):
        return E_STALE_GENERATION
    at=context_place(s,getr(r,48))
    if at==getr(s,S_SLOT_START) or getr(s,at)!=getr(r,48):
        return E_CONTEXT_CLOSED
    return 0

def structure(s:readbuf)->u64:
    if length(s)<STATE_HEADER or getr(s,S_MAGIC)!=STATE_MAGIC or getr(s,S_VERSION)!=1:
        return E_STATE
    used=getr(s,S_USED)
    count=getr(s,S_CONTEXTS)
    if used<STATE_HEADER or used>length(s) or used>MAX_EXTENT:
        return E_STATE
    if count>(used-STATE_HEADER)//16 or getr(s,S_SLOT_START)!=STATE_HEADER+count*16:
        return E_STATE
    if getr(s,S_RESERVED)!=0:
        return E_STATE
    i=168
    while i<STATE_HEADER:
        if getr(s,i)!=0:
            return E_STATE
        i=i+8
    i=S_LIMITS
    while i<L_LOOKAHEAD:
        if getr(s,i)==0:
            return E_STATE
        i=i+8
    if count>getr(s,L_CONTEXTS) or getr(s,S_SLOTS)>getr(s,L_SLOTS) or getr(s,S_PENDING)>getr(s,L_PENDING):
        return E_STATE
    at=STATE_HEADER
    last=0
    while at<getr(s,S_SLOT_START):
        serial=getr(s,at)
        if serial>=getr(s,S_NEXT_CONTEXT) or getr(s,at+8)>1:
            return E_STATE
        if at>STATE_HEADER and serial<=last:
            return E_STATE
        last=serial
        at=at+16
    count=0
    total=0
    last=0
    while at<used:
        if used-at<SLOT_HEADER:
            return E_STATE
        n=getr(s,at)
        kind=getr(s,at+SL_KIND)
        serial=getr(s,at+SL_ID)
        if n<SLOT_HEADER or n>used-at or serial>=getr(s,S_NEXT_SEGMENT):
            return E_STATE
        if count!=0 and serial<=last:
            return E_STATE
        if getr(s,at+SL_CONTEXT)>=getr(s,S_NEXT_CONTEXT) or getr(s,at+SL_RESERVED)!=0:
            return E_STATE
        first=getr(s,at+SL_FIRST)
        second=getr(s,at+SL_SECOND)
        third=getr(s,at+SL_THIRD)
        if first>MAX_EXTENT or second>MAX_EXTENT or third>MAX_EXTENT:
            return E_STATE
        if first>getr(s,L_TEXT) or second>getr(s,L_TEXT) or third>getr(s,L_TEXT):
            return E_STATE
        size=first+second+third
        if getr(s,at+SL_BYTES)!=size:
            return E_STATE
        if kind==1:
            if n!=SLOT_HEADER or getr(s,at+SL_SPACES)>1 or getr(s,at+SL_COMPLETE)>1 or getr(s,at+SL_DEST_PRESENT)!=0:
                return E_STATE
            if getr(s,at+SL_COMPLETE)==0:
                place=context_place(s,getr(s,at+SL_CONTEXT))
                if place==getr(s,S_SLOT_START) or getr(s,place)!=getr(s,at+SL_CONTEXT):
                    return E_STATE
        elif kind==2:
            if n!=SLOT_HEADER+size or getr(s,at+SL_SPACES)!=0 or getr(s,at+SL_COMPLETE)!=0 or getr(s,at+SL_DEST_PRESENT)>1:
                return E_STATE
            if getr(s,at+SL_DEST_PRESENT)==0 and third!=0:
                return E_STATE
            if valid_utf8(s,at+SLOT_HEADER,at+SLOT_HEADER+first)!=0:
                return E_STATE
            if valid_utf8(s,at+SLOT_HEADER+first,at+SLOT_HEADER+first+second)!=0:
                return E_STATE
            if valid_utf8(s,at+SLOT_HEADER+first+second,at+n)!=0:
                return E_STATE
        else:
            return E_STATE
        total=total+size
        count=count+1
        last=serial
        at=at+n
    if at!=used or count!=getr(s,S_SLOTS) or total!=getr(s,S_PENDING):
        return E_STATE
    return 0

def lookahead_profile(r:readbuf,at:u64,n:u64)->u64:
    stop=at+n
    count=0
    previous=0
    while at<stop:
        pair=decode(r,at)
        current=choose((klass(pair & 4294967295) & 3)!=0,1,0)
        if current!=0 and previous==0:
            count=count+1
            if count>4097:
                return E_PROFILE
        previous=current
        at=pair >> 32
    return 0

def cross(s:readbuf,b:readbuf,i:readbuf,t:mutbuf,m:mutbuf)->u64:
    if getr(s,S_OWNER)>=getr(i,24):
        return E_IDENTITY
    if getr(s,S_USED)+getr(b,8)+80>MAX_EXTENT:
        return E_PROFILE
    at=getr(s,S_SLOT_START)
    count=0
    while at<getr(s,S_USED):
        if getr(s,at+SL_KIND)==1:
            key=getr(s,at+SL_ID)
            place=bank_locate(b,key)
            if place==getr(b,8) or getr(b,place)!=key:
                return E_STATE
            if bank_restore_valid(b,place,t,m)!=0:
                return E_STATE
            if getm(t,16)!=getr(s,S_GENERATION) or getm(t,24)!=1:
                return E_STATE
            if getm(m,24)-getm(m,16)!=getr(s,at+SL_FIRST) or getm(m,40)-getm(m,32)!=getr(s,at+SL_SECOND) or getm(m,56)-getm(m,48)!=getr(s,at+SL_THIRD):
                return E_STATE
            index=0
            while index<6:
                if getm(m,80+index*8)!=effective(index,getr(s,L_TEXT+index*8)):
                    return E_STATE
                index=index+1
            complete=0
            if getm(t,80)!=0:
                complete=getm(t,64) | map_complete(m,getm(m,160),getm(m,168))
            if complete!=getr(s,at+SL_COMPLETE):
                return E_STATE
            if getr(s,L_LOOKAHEAD)>4096:
                if lookahead_profile(m,getm(m,16),getm(m,24)-getm(m,16))!=0:
                    return E_STATE
            count=count+1
        at=at+getr(s,at)
    if count!=getr(b,16):
        return E_STATE
    return 0

def snapshot(s:readbuf,b:readbuf,o:mutbuf)->u64:
    if length(o)<SNAPSHOT_BYTES:
        return E_SMALL
    fill_range(o,0,SNAPSHOT_BYTES,0)
    put(o,0,SNAPSHOT_MAGIC)
    put(o,8,SNAPSHOT_BYTES)
    put(o,16,1)
    at=24
    while at<=72:
        put(o,at,getr(s,at))
        at=at+8
    put(o,80,getr(s,S_USED))
    put(o,88,getr(b,8))
    return 0

def reserve(s:readbuf,n:u64)->u64:
    if n>MAX_EXTENT-getr(s,S_USED) or n>length(s)-getr(s,S_USED):
        return E_PROFILE
    return 0

def slot_budget(s:readbuf,size:u64)->u64:
    if getr(s,S_SLOTS)>=getr(s,L_SLOTS):
        return E_SLOTS
    if size>getr(s,L_PENDING)-getr(s,S_PENDING):
        return E_PENDING_TEXT
    return 0

def events_init(e:mutbuf)->u64:
    fill_range(e,0,EVENT_HEADER,0)
    put(e,0,EVENT_MAGIC)
    put(e,8,EVENT_HEADER)
    put(e,24,EVENT_ROW)
    put(e,40,1)
    return 0

def event_base(s:readbuf,e:mutbuf,kind:u64,context:u64,segment:u64,pts:u64,present:u64)->u64:
    at=getm(e,8)
    if at>length(e) or EVENT_ROW>length(e)-at:
        return E_PROFILE
    fill_range(e,at,EVENT_ROW,0)
    put(e,at+EV_KIND,kind)
    put(e,at+EV_CTX_OWNER,getr(s,S_OWNER))
    put(e,at+EV_CTX_GENERATION,getr(s,S_GENERATION))
    put(e,at+EV_CTX_SERIAL,context)
    if kind!=3:
        put(e,at+EV_SEG_PRESENT,1)
        put(e,at+EV_SEG_OWNER,getr(s,S_OWNER))
        put(e,at+EV_SEG_GENERATION,getr(s,S_GENERATION))
        put(e,at+EV_SEG_SERIAL,segment)
    put(e,at+EV_PTS_PRESENT,present)
    if present!=0:
        put(e,at+EV_PTS,pts)
    put(e,8,at+EVENT_ROW)
    put(e,16,getm(e,16)+1)
    return 0

def event_span(e:mutbuf,p:mutbuf,r:readbuf,field:u64,begin:u64,size:u64)->u64:
    used=getm(e,32)
    if size>length(p)-used:
        return E_PROFILE
    at=getm(e,8)-EVENT_ROW
    put(e,at+field,used)
    put(e,at+field+8,size)
    copy_bytes(p,r,used,begin,size)
    put(e,32,used+size)
    return 0

def skipped_event(s:readbuf,slot:u64,e:mutbuf,p:mutbuf,pts:u64,present:u64)->u64:
    rc=event_base(s,e,2,getr(s,slot+SL_CONTEXT),getr(s,slot+SL_ID),pts,present)
    if rc!=0:
        return rc
    at=getm(e,8)-EVENT_ROW
    put(e,at+EV_WORD_PRESENT,1)
    put(e,at+EV_SOURCE_PRESENT,1)
    put(e,at+EV_DEST_PRESENT,getr(s,slot+SL_DEST_PRESENT))
    begin=slot+SLOT_HEADER
    first=getr(s,slot+SL_FIRST)
    second=getr(s,slot+SL_SECOND)
    rc=event_span(e,p,s,EV_WORD,begin,first)
    if rc!=0:
        return rc
    rc=event_span(e,p,s,EV_SOURCE,begin+first,second)
    if rc!=0:
        return rc
    if getr(s,slot+SL_DEST_PRESENT)!=0:
        return event_span(e,p,s,EV_DEST,begin+first+second,getr(s,slot+SL_THIRD))
    return 0

def flush(s:mutbuf,b:mutbuf,e:mutbuf,p:mutbuf,pts:u64,present:u64)->u64:
    at=getm(s,S_SLOT_START)
    while at<getm(s,S_USED):
        kind=getm(s,at+SL_KIND)
        if kind==1 and getm(s,at+SL_COMPLETE)==0:
            return 0
        if kind==2:
            rc=skipped_event(s,at,e,p,pts,present)
            if rc!=0:
                return rc
        else:
            key=getm(s,at+SL_ID)
            rc=bank_remove(b,key,bank_locate(b,key))
            if rc!=0:
                return E_STATE
        n=getm(s,at)
        used=getm(s,S_USED)
        put(s,S_PENDING,getm(s,S_PENDING)-getm(s,at+SL_BYTES))
        move_within(s,at,at+n,used-at-n)
        fill_range(s,used-n,n,0)
        put(s,S_USED,used-n)
        put(s,S_SLOTS,getm(s,S_SLOTS)-1)
    return 0

def active(s:readbuf,context:u64,begin:u64)->u64:
    at=begin
    while at<getr(s,S_USED):
        if getr(s,at+SL_CONTEXT)==context and getr(s,at+SL_KIND)==1 and getr(s,at+SL_COMPLETE)==0:
            return at
        at=at+getr(s,at)
    return at

def result_id(s:readbuf,q:mutbuf,serial:u64)->u64:
    put(q,8,getr(s,S_OWNER))
    put(q,16,getr(s,S_GENERATION))
    put(q,24,serial)
    return 0

def result(r:readbuf,q:readbuf,o:mutbuf)->u64:
    fill_range(o,0,RESULT_BYTES,0)
    put(o,0,RESULT_MAGIC)
    put(o,8,RESULT_BYTES)
    put(o,16,1)
    op=getr(r,24)
    put(o,24,op)
    if op<=3:
        put(o,32,getr(q,8))
        put(o,40,getr(q,16))
        put(o,48,getr(q,24))
    if op==6:
        put(o,56,getr(q,32))
    return 0

def tracker_packet(s:readbuf,r:readbuf,o:mutbuf)->u64:
    fill_range(o,0,136,0)
    put(o,0,827346259)
    put(o,16,1)
    index=0
    while index<6:
        put(o,24+index*8,effective(index,getr(s,L_TEXT+index*8)))
        index=index+1
    index=0
    at=136
    while index<3:
        n=getr(r,88+index*16)
        put(o,72+index*16,at)
        put(o,80+index*16,n)
        copy_bytes(o,r,at,getr(r,80+index*16),n)
        at=at+n
        index=index+1
    return 0

def open_context(s:mutbuf,q:mutbuf,r:readbuf)->u64:
    count=getm(s,S_CONTEXTS)
    if count>=getm(s,L_CONTEXTS):
        return E_CONTEXTS
    serial=getm(s,S_NEXT_CONTEXT)
    if serial==U64_MAX:
        return E_IDENTITY_EXHAUSTED
    rc=reserve(s,16)
    if rc!=0:
        return rc
    used=getm(s,S_USED)
    at=getm(s,S_SLOT_START)
    move_within(s,at+16,at,used-at)
    put(s,at,serial)
    put(s,at+8,getr(r,64))
    put(s,S_SLOT_START,at+16)
    put(s,S_USED,used+16)
    put(s,S_CONTEXTS,count+1)
    put(s,S_NEXT_CONTEXT,serial+1)
    return result_id(s,q,serial)

def register(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf,r:readbuf)->u64:
    rc=context_check(s,r)
    if rc!=0:
        return rc
    spoken=getr(r,24)==2
    first=getr(r,88)
    second=getr(r,104)
    third=getr(r,120)
    if not spoken:
        if first>getm(s,L_TEXT) or second>getm(s,L_TEXT) or third>getm(s,L_TEXT):
            return E_TEXT_BYTES
    size=first+second+third
    rc=slot_budget(s,size)
    if rc!=0:
        return rc
    if spoken:
        if first>getm(s,L_TEXT) or second>getm(s,L_TEXT) or third>getm(s,L_TEXT):
            return E_TEXT_BYTES
        if first>65536 or second>65536 or third>65536:
            return E_PROFILE
        if getm(s,L_LOOKAHEAD)>4096:
            rc=lookahead_profile(r,getr(r,80),first)
            if rc!=0:
                return rc
        rc=tracker_new(s,r,t,m)
        if rc!=0:
            return problem(s,rc)
    serial=getm(s,S_NEXT_SEGMENT)
    if serial==U64_MAX:
        return E_IDENTITY_EXHAUSTED
    n=SLOT_HEADER
    if not spoken:
        n=n+size
    rc=reserve(s,n)
    if rc!=0:
        return rc
    if spoken:
        rc=bank_put(b,serial,t,m,bank_locate(b,serial))
        if rc!=0:
            return problem(s,rc)
    at=getm(s,S_USED)
    fill_range(s,at,n,0)
    put(s,at,n)
    put(s,at+SL_KIND,choose(spoken,1,2))
    put(s,at+SL_ID,serial)
    put(s,at+SL_CONTEXT,getr(r,48))
    put(s,at+SL_BYTES,size)
    put(s,at+SL_FIRST,first)
    put(s,at+SL_SECOND,second)
    put(s,at+SL_THIRD,third)
    if spoken:
        put(s,at+SL_SPACES,getr(r,64))
    else:
        put(s,at+SL_DEST_PRESENT,getr(r,72))
        copy_bytes(s,r,at+SLOT_HEADER,getr(r,80),first)
        copy_bytes(s,r,at+SLOT_HEADER+first,getr(r,96),second)
        if getr(r,72)!=0:
            copy_bytes(s,r,at+SLOT_HEADER+first+second,getr(r,112),third)
    put(s,S_USED,at+n)
    put(s,S_SLOTS,getm(s,S_SLOTS)+1)
    put(s,S_PENDING,getm(s,S_PENDING)+size)
    put(s,S_NEXT_SEGMENT,serial+1)
    result_id(s,q,serial)
    if not spoken:
        return flush(s,b,e,p,0,0)
    return 0

def restore(b:readbuf,key:u64,t:mutbuf,m:mutbuf)->u64:
    if bank_unpack(b,key,t,m,bank_locate(b,key))!=0:
        return E_STATE
    return 0

def completion_event(s:readbuf,slot:u64,t:readbuf,m:readbuf,e:mutbuf,p:mutbuf,pts:u64,kind:u64)->u64:
    if getr(t,96)==0 and getr(t,128)==0:
        return 0
    rc=event_base(s,e,kind,getr(s,slot+SL_CONTEXT),getr(s,slot+SL_ID),pts,1)
    if rc!=0:
        return rc
    at=getm(e,8)-EVENT_ROW
    context=context_place(s,getr(s,slot+SL_CONTEXT))
    put(e,at+EV_APPEND,getr(s,context+8))
    put(e,at+EV_SPACES,getr(s,slot+SL_SPACES))
    put(e,at+EV_COMPLETE,getr(t,64) | map_complete(m,getr(m,160),getr(m,168)))
    put(e,at+EV_SUPPRESS,getr(t,152))
    put(e,at+EV_EVIDENCE,getr(t,160))
    put(e,at+EV_GENERATION,getr(t,16))
    put(e,at+EV_DISPLAY_POS,getr(t,32))
    put(e,at+EV_RAW_POS,getr(m,176)+getr(m,168))
    put(e,at+EV_SPAN_PRESENT,getr(t,120))
    put(e,at+EV_SPAN_START,getr(t,136))
    put(e,at+EV_SPAN_END,getr(t,144))
    put(e,at+EV_WORD_PRESENT,getr(t,88))
    put(e,at+EV_OVERFLOW_PRESENT,getr(t,104))
    put(e,at+EV_SOURCE_PRESENT,getr(t,120))
    index=0
    begin=256
    while index<3:
        size=getr(t,96+index*16)
        if getr(t,88+index*16)!=0:
            rc=event_span(e,p,t,EV_WORD+index*16,begin,size)
            if rc!=0:
                return rc
        begin=begin+size
        index=index+1
    return 0

def unmatched(s:readbuf,q:readbuf,e:mutbuf,p:mutbuf,context:u64,pts:u64)->u64:
    rc=event_base(s,e,3,context,0,pts,1)
    if rc!=0:
        return rc
    put(e,getm(e,8)-EVENT_ROW+EV_WORD_PRESENT,1)
    return event_span(e,p,q,EV_WORD,64,getr(q,0))

def process(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf,r:readbuf)->u64:
    rc=context_check(s,r)
    if rc!=0:
        return rc
    n=getr(r,88)
    if n>getm(s,L_WORD):
        return E_WORD_BYTES
    if n>4096:
        return E_PROFILE
    put(q,0,n)
    copy_bytes(q,r,64,getr(r,80),n)
    running=1
    while running!=0:
        slot=active(s,getr(r,48),getm(s,S_SLOT_START))
        if slot==getm(s,S_USED):
            if getm(q,0)!=0:
                return unmatched(s,q,e,p,getr(r,48),getr(r,56))
            return 0
        key=getm(s,slot+SL_ID)
        rc=restore(b,key,t,m)
        if rc!=0:
            return rc
        fits=map_belongs(m,q,64,64+getm(q,0))
        if fits==0:
            next=active(s,getr(r,48),slot+getm(s,slot))
            if next<getm(s,S_USED):
                rc=restore(b,getm(s,next+SL_ID),t,m)
                if rc!=0:
                    return rc
                fits=map_belongs(m,q,64,64+getm(q,0))
            if fits==0:
                return unmatched(s,q,e,p,getr(r,48),getr(r,56))
            rc=restore(b,key,t,m)
            if rc!=0:
                return rc
        put(s,slot+SL_SPACES,getm(s,slot+SL_SPACES) | getr(r,64))
        rc=tracker_word(t,m,q,getm(s,S_GENERATION),0)
        if rc!=0:
            return problem(s,rc)
        done=getm(t,64) | map_complete(m,getm(m,160),getm(m,168))
        put(s,slot+SL_COMPLETE,done)
        rc=bank_put(b,key,t,m,bank_locate(b,key))
        if rc!=0:
            return problem(s,rc)
        rc=completion_event(s,slot,t,m,e,p,getr(r,56),choose(getm(t,160)==2,1,0))
        if rc!=0:
            return rc
        rc=flush(s,b,e,p,getr(r,56),1)
        if rc!=0:
            return rc
        n=getm(t,112)
        if done!=0 and getm(t,104)!=0 and n!=0:
            put(q,0,n)
            copy_bytes(q,t,64,256+getm(t,96),n)
        else:
            running=0
    return 0

def close_context(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf,r:readbuf)->u64:
    rc=context_check(s,r)
    if rc!=0:
        return rc
    slot=active(s,getr(r,48),getm(s,S_SLOT_START))
    while slot<getm(s,S_USED):
        key=getm(s,slot+SL_ID)
        rc=restore(b,key,t,m)
        if rc!=0:
            return rc
        put(q,0,0)
        rc=tracker_word(t,m,q,getm(s,S_GENERATION),1)
        if rc!=0:
            return problem(s,rc)
        put(s,slot+SL_COMPLETE,1)
        rc=bank_put(b,key,t,m,bank_locate(b,key))
        if rc!=0:
            return problem(s,rc)
        rc=completion_event(s,slot,t,m,e,p,getr(r,56),1)
        if rc!=0:
            return rc
        rc=flush(s,b,e,p,getr(r,56),1)
        if rc!=0:
            return rc
        slot=active(s,getr(r,48),getm(s,S_SLOT_START))
    place=context_place(s,getr(r,48))
    used=getm(s,S_USED)
    move_within(s,place,place+16,used-place-16)
    fill_range(s,used-16,16,0)
    put(s,S_USED,used-16)
    put(s,S_SLOT_START,getm(s,S_SLOT_START)-16)
    put(s,S_CONTEXTS,getm(s,S_CONTEXTS)-1)
    return flush(s,b,e,p,getr(r,56),1)

def interrupt(s:mutbuf,b:mutbuf,q:mutbuf)->u64:
    generation=getm(s,S_GENERATION)
    if generation==U64_MAX:
        return E_IDENTITY_EXHAUSTED
    fill_range(s,STATE_HEADER,getm(s,S_USED)-STATE_HEADER,0)
    put(s,S_USED,STATE_HEADER)
    put(s,S_GENERATION,generation+1)
    put(s,S_CONTEXTS,0)
    put(s,S_SLOTS,0)
    put(s,S_PENDING,0)
    put(s,S_SLOT_START,STATE_HEADER)
    fill_range(b,0,getm(b,8),0)
    bank_init(b)
    put(q,32,generation+1)
    return 0

def run(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf,r:readbuf)->u64:
    op=getr(r,24)
    if op==1:
        return open_context(s,q,r)
    if op==2 or op==3:
        return register(s,b,t,m,q,e,p,r)
    if op==4:
        return process(s,b,t,m,q,e,p,r)
    if op==5:
        return close_context(s,b,t,m,q,e,p,r)
    return interrupt(s,b,q)
