from __future__ import annotations
# Typed authoring only. These operations compile to HIA, never run on the host.

def span(p:readbuf,begin:u64,size:u64)->u64:
    if begin>length(p) or size>length(p)-begin:
        return E_ARGUMENT
    if size>0 and begin<REQUEST_BYTES:
        return E_ARGUMENT
    if valid_utf8(p,begin,begin+size)!=0:
        return E_UTF8
    return 0

def packet(p:readbuf,constructor:u64)->u64:
    if length(p)<REQUEST_BYTES or length(p)>MAX_EXTENT:
        return E_ARGUMENT
    if getr(p,0)!=REQUEST_MAGIC or getr(p,8)!=1 or getr(p,24)!=length(p):
        return E_ARGUMENT
    op=getr(p,16)
    if constructor!=0:
        if op!=0 or getr(p,40)>1 or getr(p,48)>1 or getr(p,80)>1:
            return E_ARGUMENT
        rc=span(p,getr(p,64),getr(p,72))
        if rc!=0:
            return rc
        if getr(p,80)!=0:
            return span(p,getr(p,88),getr(p,96))
        return 0
    if op<1 or op>9:
        return E_ARGUMENT
    if op==1:
        if getr(p,96)>1:
            return E_ARGUMENT
        i=32
        while i<=80:
            rc=span(p,getr(p,i),getr(p,i+8))
            if rc!=0:
                return rc
            i=i+16
    if op==2:
        if getr(p,64)>1 or getr(p,104)>1:
            return E_ARGUMENT
        rc=span(p,getr(p,32),getr(p,40))
        if rc!=0:
            return rc
        rc=span(p,getr(p,48),getr(p,56))
        if rc!=0:
            return rc
        if getr(p,64)!=0:
            rc=span(p,getr(p,72),getr(p,80))
            if rc!=0:
                return rc
        return span(p,getr(p,88),getr(p,96))
    if op==3:
        if getr(p,56)>1:
            return E_ARGUMENT
        return span(p,getr(p,32),getr(p,40))
    return 0

def configuration(p:readbuf)->u64:
    i=104
    while i<208:
        if i!=168 and getr(p,i)==0:
            return E_INVALID_LIMITS
        i=i+8
    if getr(p,112)==U64_MAX:
        return E_INVALID_LIMITS
    return 0

def effective_limit(index:u64,value:u64)->u64:
    cap=4096
    if index==0:
        cap=65536
    if index==4:
        cap=4000000
    return minimum(value,cap)

def tracker_problem(s:readbuf,rc:u64)->u64:
    index=U64_MAX
    if rc>=2147483665 and rc<=2147483669:
        index=rc-2147483665
    if index!=U64_MAX:
        original=getr(s,L_TEXT+index*8)
        if original!=effective_limit(index,original):
            return E_PROFILE
    return errors(rc)

def lookahead_profile(p:readbuf,begin:u64,n:u64)->u64:
    end=begin+n
    runs=0
    previous=0
    while begin<end:
        pair=decode(p,begin)
        current=choose((klass(pair & 4294967295) & 3)!=0,1,0)
        if current!=0 and previous==0:
            runs=runs+1
            if runs>4097:
                return E_PROFILE
        previous=current
        begin=pair >> 32
    return 0

def configuration_tail(p:readbuf)->u64:
    if getr(p,80)!=0 and getr(p,96)>64:
        return E_LANGUAGE_BYTES
    if getr(p,72)==0 or getr(p,72)>1024 or getr(p,56)==0:
        return 2147490065
    return 0

def initialize(p:readbuf,s:mutbuf,owner:u64)->u64:
    context_length=getr(p,72)
    language_length=choose(getr(p,80)!=0,getr(p,96),0)
    used=STATE_HEADER+context_length+language_length
    if used>length(s):
        return E_SMALL
    fill_range(s,0,used,0)
    put(s,S_MAGIC,STATE_MAGIC)
    put(s,S_USED,used)
    put(s,S_VERSION,1)
    put(s,S_OWNER,owner)
    put(s,S_GENERATION,getr(p,32))
    put(s,S_SEQ_GENERATION,getr(p,32))
    put(s,S_REPORTING,getr(p,48))
    put(s,S_APPEND,getr(p,40))
    put(s,S_MAX_ANCHORS,getr(p,56))
    put(s,S_CONTEXT_OFFSET,STATE_HEADER)
    put(s,S_CONTEXT_LENGTH,context_length)
    put(s,S_LANGUAGE_PRESENT,getr(p,80))
    put(s,S_LANGUAGE_OFFSET,STATE_HEADER+context_length)
    put(s,S_LANGUAGE_LENGTH,language_length)
    put(s,S_RECORDS,used)
    copy_bytes(s,p,STATE_HEADER,getr(p,64),context_length)
    if language_length>0:
        copy_bytes(s,p,STATE_HEADER+context_length,getr(p,88),language_length)
    i=0
    while i<13:
        put(s,S_LIMITS+i*8,getr(p,104+i*8))
        i=i+1
    return 0

def metadata_valid(s:readbuf)->u64:
    if length(s)<STATE_HEADER or getr(s,S_MAGIC)!=STATE_MAGIC or getr(s,S_VERSION)!=1:
        return E_STATE
    used=getr(s,S_USED)
    records=getr(s,S_RECORDS)
    if used>length(s) or used>MAX_EXTENT or records<STATE_HEADER or records>used:
        return E_STATE
    if getr(s,S_RESERVED)!=0 or getr(s,S_CLOSED)>1 or getr(s,S_REPORTING)>1:
        return E_STATE
    if getr(s,S_APPEND)>1 or getr(s,S_BASELINE_PRESENT)>1 or getr(s,S_LANGUAGE_PRESENT)>1:
        return E_STATE
    if getr(s,S_CONTEXT_OFFSET)!=STATE_HEADER or getr(s,S_CONTEXT_LENGTH)==0 or getr(s,S_CONTEXT_LENGTH)>1024:
        return E_STATE
    ce=STATE_HEADER+getr(s,S_CONTEXT_LENGTH)
    if getr(s,S_LANGUAGE_OFFSET)!=ce or getr(s,S_LANGUAGE_LENGTH)>64:
        return E_STATE
    if getr(s,S_LANGUAGE_PRESENT)==0 and getr(s,S_LANGUAGE_LENGTH)!=0:
        return E_STATE
    if records!=ce+getr(s,S_LANGUAGE_LENGTH) or valid_utf8(s,STATE_HEADER,records)!=0:
        return E_STATE
    if getr(s,S_MAX_ANCHORS)==0 or getr(s,S_SEQ_GENERATION)<getr(s,S_GENERATION):
        return E_STATE
    if getr(s,S_CLOSED)==0 and getr(s,S_SEQ_GENERATION)!=getr(s,S_GENERATION):
        return E_STATE
    if getr(s,S_BASELINE_PRESENT)==0:
        if getr(s,S_BASELINE)!=0 or getr(s,S_LAST)!=0:
            return E_STATE
    else:
        if getr(s,S_LAST)<getr(s,S_BASELINE) or getr(s,S_EARLY_COUNT)!=0:
            return E_STATE
    i=S_LIMITS
    while i<S_LIMITS+104:
        if i!=L_LOOKAHEAD and getr(s,i)==0:
            return E_STATE
        i=i+8
    if getr(s,L_SLOTS)==U64_MAX:
        return E_STATE
    i=344
    while i<STATE_HEADER:
        if getr(s,i)!=0:
            return E_STATE
        i=i+8
    return 0

def slot_valid(s:readbuf,b:readbuf,at:u64)->u64:
    n=getr(s,at)
    kind=getr(s,at+8)
    if n<SLOT_HEADER or getr(s,at+SL_PENDING)>1 or getr(s,at+SL_TIMED_SPACES)>1 or getr(s,at+SL_WORD_SPACES)>1:
        return E_STATE
    name=getr(s,at+SL_NAME)
    display=getr(s,at+SL_DISPLAY)
    synthesis=getr(s,at+SL_SYNTHESIS)
    original=getr(s,at+SL_ORIGINAL)
    destination=getr(s,at+SL_DESTINATION)
    if display>MAX_EXTENT or synthesis>MAX_EXTENT or original>MAX_EXTENT or destination>MAX_EXTENT:
        return E_STATE
    if name>128 or display>getr(s,L_TEXT) or synthesis>getr(s,L_TEXT) or original>getr(s,L_TEXT):
        return E_STATE
    if getr(s,at+SL_DESTINATION_PRESENT)>1 or destination>getr(s,L_TEXT):
        return E_STATE
    if getr(s,at+SL_DESTINATION_PRESENT)==0 and destination!=0:
        return E_STATE
    if getr(s,at+104)!=0 or getr(s,at+112)!=0 or getr(s,at+120)!=0:
        return E_STATE
    if kind==K_TRACKED:
        if n!=SLOT_HEADER+name or destination!=0 or getr(s,at+SL_DESTINATION_PRESENT)!=0:
            return E_STATE
        if getr(s,at+SL_BYTES)!=display+synthesis+original:
            return E_STATE
        if getr(s,at+SL_PENDING)!=1-getr(s,S_BASELINE_PRESENT):
            return E_STATE
        place=bank_locate(b,getr(s,at+SL_ID))
        if place==getr(b,8) or getr(b,place)!=getr(s,at+SL_ID):
            return E_STATE
        tb=place+32
        mb=tb+getr(b,place+8)
        if getr(b,tb+16)!=getr(s,S_GENERATION) or getr(b,tb+24)!=1:
            return E_STATE
        if getr(b,mb+24)-getr(b,mb+16)!=synthesis or getr(b,mb+40)-getr(b,mb+32)!=display or getr(b,mb+56)-getr(b,mb+48)!=original:
            return E_STATE
        if getr(s,L_LOOKAHEAD)>4096:
            if lookahead_profile(b,mb+getr(b,mb+16),synthesis)!=0:
                return E_STATE
        i=0
        while i<6:
            if getr(b,mb+80+i*8)!=effective_limit(i,getr(s,L_TEXT+i*8)):
                return E_STATE
            i=i+1
    else:
        if n!=SLOT_HEADER+name+display+original+destination or synthesis!=0 or getr(s,at+SL_PENDING)!=0:
            return E_STATE
        if getr(s,at+SL_BYTES)!=display+original+destination:
            return E_STATE
    if valid_utf8(s,at+SLOT_HEADER,at+n)!=0:
        return E_STATE
    return 0

def record_total(s:readbuf,mask:u64,field:u64,pending_only:u64)->u64:
    at=getr(s,S_RECORDS)
    total=0
    while at<getr(s,S_USED):
        kind=getr(s,at+8)
        if ((1 << kind) & mask)!=0:
            if pending_only==0 or getr(s,at+SL_PENDING)!=0:
                total=total+choose(field==0,1,getr(s,at+field))
        at=at+getr(s,at)
    return total

def records_valid(s:readbuf,b:readbuf)->u64:
    at=getr(s,S_RECORDS)
    used=getr(s,S_USED)
    have_id=0
    last_id=0
    while at<used:
        if used-at<WORD_HEADER:
            return E_STATE
        n=getr(s,at)
        kind=getr(s,at+8)
        if n<WORD_HEADER or n>used-at:
            return E_STATE
        if kind==K_TRACKED or kind==K_SKIPPED:
            rc=slot_valid(s,b,at)
            if rc!=0:
                return rc
            serial=getr(s,at+SL_ID)
            if serial>=getr(s,S_NEXT_SEGMENT) or (have_id!=0 and serial<=last_id):
                return E_STATE
            have_id=1
            last_id=serial
        else:
            if kind!=K_EARLY and kind!=K_BUFFERED:
                return E_STATE
            size=getr(s,at+W_BYTES)
            if n!=WORD_HEADER+size or size>getr(s,L_WORD) or size>4096 or getr(s,at+W_SPACES)>1:
                return E_STATE
            if getr(s,at+40)!=0 or getr(s,at+48)!=0 or getr(s,at+56)!=0:
                return E_STATE
            if valid_utf8(s,at+WORD_HEADER,at+n)!=0:
                return E_STATE
            if kind==K_BUFFERED and getr(s,S_BASELINE_PRESENT)==0:
                return E_STATE
        at=at+n
    if at!=used or record_total(s,6,0,0)!=getr(s,S_SLOT_COUNT) or record_total(s,2,0,0)!=getr(b,16):
        return E_STATE
    if record_total(s,6,SL_BYTES,0)!=getr(s,S_CORE_BYTES) or record_total(s,2,SL_DISPLAY,0)!=getr(s,S_ANCHOR_BYTES):
        return E_STATE
    if record_total(s,8,0,0)!=getr(s,S_EARLY_COUNT) or record_total(s,8,W_BYTES,0)!=getr(s,S_EARLY_BYTES):
        return E_STATE
    if record_total(s,16,0,0)!=getr(s,S_BUFFERED_COUNT) or record_total(s,16,W_BYTES,0)!=getr(s,S_BUFFERED_BYTES):
        return E_STATE
    if record_total(s,2,0,1)!=getr(s,S_PENDING_COUNT) or record_total(s,2,SL_BYTES,1)!=getr(s,S_PENDING_BYTES):
        return E_STATE
    if getr(s,S_SLOT_COUNT)>getr(s,L_SLOTS) or getr(s,S_CORE_BYTES)+getr(s,S_ANCHOR_BYTES)+getr(s,S_BUFFERED_BYTES)>getr(s,L_PENDING_TEXT):
        return E_STATE
    if getr(s,S_EARLY_COUNT)>getr(s,L_BUFFERED_WORDS) or getr(s,S_BUFFERED_COUNT)>getr(s,L_BUFFERED_WORDS):
        return E_STATE
    if getr(s,S_EARLY_BYTES)>getr(s,L_BUFFERED_BYTES) or getr(s,S_BUFFERED_BYTES)>getr(s,L_BUFFERED_BYTES):
        return E_STATE
    if getr(s,S_PENDING_COUNT)>getr(s,L_PENDING_EVENTS) or getr(s,S_PENDING_BYTES)>getr(s,L_PENDING_EVENT_BYTES):
        return E_STATE
    if getr(s,S_CLOSED)!=0 and used!=getr(s,S_RECORDS):
        return E_STATE
    return 0

def snapshot(s:readbuf,o:mutbuf,bank_used:u64)->u64:
    if length(o)<SNAPSHOT_BYTES:
        return E_SMALL
    fill_range(o,0,SNAPSHOT_BYTES,0)
    put(o,0,SNAPSHOT_MAGIC)
    put(o,8,SNAPSHOT_BYTES)
    put(o,16,1)
    put(o,24,getr(s,S_OWNER))
    put(o,32,getr(s,S_GENERATION))
    put(o,48,getr(s,S_BASELINE_PRESENT))
    put(o,56,getr(s,S_BASELINE))
    put(o,64,getr(s,S_LAST))
    put(o,72,getr(s,S_CLOSED))
    put(o,80,choose(getr(s,S_LAST)!=U64_MAX,1,0))
    put(o,88,choose(getr(s,S_LAST)!=U64_MAX,getr(s,S_LAST)+1,0))
    put(o,96,getr(s,S_SLOT_COUNT))
    put(o,104,getr(s,S_CORE_BYTES)+getr(s,S_ANCHOR_BYTES)+getr(s,S_BUFFERED_BYTES))
    put(o,112,getr(s,S_EARLY_COUNT))
    put(o,120,getr(s,S_EARLY_BYTES))
    put(o,128,getr(s,S_BUFFERED_COUNT))
    put(o,136,getr(s,S_BUFFERED_BYTES))
    put(o,144,getr(s,S_PENDING_COUNT))
    put(o,152,getr(s,S_PENDING_BYTES))
    put(o,160,getr(s,S_NEXT_SEGMENT))
    put(o,168,getr(s,S_SEQ_GENERATION))
    put(o,176,getr(s,S_USED))
    put(o,184,bank_used)
    return SNAPSHOT_BYTES

def compact(s:mutbuf)->u64:
    at=getm(s,S_RECORDS)
    target=at
    used=getm(s,S_USED)
    while at<used:
        n=getm(s,at)
        if getm(s,at+8)!=0:
            move_within(s,target,at,n)
            target=target+n
        at=at+n
    fill_range(s,target,used-target,0)
    put(s,S_USED,target)
    return 0

def cancel(s:mutbuf,b:mutbuf)->u64:
    begin=getm(s,S_RECORDS)
    fill_range(s,begin,getm(s,S_USED)-begin,0)
    put(s,S_USED,begin)
    fill_range(s,S_SLOT_COUNT,72,0)
    put(s,S_CLOSED,1)
    generation=getm(s,S_SEQ_GENERATION)
    if generation!=U64_MAX:
        put(s,S_SEQ_GENERATION,generation+1)
    fill_range(b,0,getm(b,8),0)
    return bank_init(b)

def refresh(s:mutbuf)->u64:
    put(s,S_SLOT_COUNT,record_total(s,6,0,0))
    put(s,S_CORE_BYTES,record_total(s,6,SL_BYTES,0))
    put(s,S_ANCHOR_BYTES,record_total(s,2,SL_DISPLAY,0))
    put(s,S_EARLY_COUNT,record_total(s,8,0,0))
    put(s,S_EARLY_BYTES,record_total(s,8,W_BYTES,0))
    put(s,S_BUFFERED_COUNT,record_total(s,16,0,0))
    put(s,S_BUFFERED_BYTES,record_total(s,16,W_BYTES,0))
    put(s,S_PENDING_COUNT,record_total(s,2,0,1))
    put(s,S_PENDING_BYTES,record_total(s,2,SL_BYTES,1))
    return 0

def budget(s:mutbuf)->u64:
    refresh(s)
    if getm(s,S_SLOT_COUNT)>getm(s,L_SLOTS):
        return E_SLOTS
    if getm(s,S_CORE_BYTES)+getm(s,S_ANCHOR_BYTES)+getm(s,S_BUFFERED_BYTES)>getm(s,L_PENDING_TEXT):
        return E_PENDING_TEXT
    return 0

def reserve(s:readbuf,n:u64)->u64:
    if n>MAX_EXTENT-getr(s,S_USED) or n>length(s)-getr(s,S_USED):
        return E_PROFILE
    return 0

def next_slot(s:readbuf,begin:u64,tracked:u64)->u64:
    at=begin
    used=getr(s,S_USED)
    while at<used:
        kind=getr(s,at+8)
        if kind==K_TRACKED or (tracked==0 and kind==K_SKIPPED):
            return at
        at=at+getr(s,at)
    return used

def enqueue(s:mutbuf,q:readbuf,kind:u64)->u64:
    n=getr(q,0)
    refresh(s)
    if kind==K_EARLY:
        if getm(s,S_EARLY_COUNT)>=getm(s,L_BUFFERED_WORDS):
            return E_EARLY_WORDS
        if n>getm(s,L_BUFFERED_BYTES)-getm(s,S_EARLY_BYTES):
            return E_EARLY_BYTES
    else:
        if getm(s,S_BUFFERED_COUNT)>=getm(s,L_BUFFERED_WORDS):
            return E_BUFFERED_WORDS
        if n>getm(s,L_BUFFERED_BYTES)-getm(s,S_BUFFERED_BYTES):
            return E_BUFFERED_BYTES
    rc=reserve(s,WORD_HEADER+n)
    if rc!=0:
        return rc
    at=getm(s,S_USED)
    fill_range(s,at,WORD_HEADER,0)
    put(s,at,WORD_HEADER+n)
    put(s,at+W_TYPE,kind)
    put(s,at+W_PTS,getr(q,8))
    put(s,at+W_SPACES,getr(q,16))
    put(s,at+W_BYTES,n)
    copy_bytes(s,q,at+WORD_HEADER,32,n)
    put(s,S_USED,at+WORD_HEADER+n)
    return refresh(s)

def errors(rc:u64)->u64:
    if rc==0:
        return 0
    if rc>=2147483664 and rc<=2147483671:
        return rc+5632
    if rc==2147483674 or rc==2147489537+4:
        return E_ALLOC
    if rc==2147483651 or rc==2147489542:
        return E_PROFILE
    return E_STATE

def seconds(bits:u64,q:mutbuf)->u64:
    magnitude=bits & 9223372036854775807
    if magnitude>=9218868437227405312 or (bits >> 63)!=0 and magnitude!=0:
        return E_INVALID_TIMESTAMP
    nanos=f64_mul(bits,4741671816366391296)
    if (nanos & 9223372036854775807)>=4895412794951729152:
        return E_INVALID_TIMESTAMP
    put(q,8,f64_to_u64(nanos))
    return 0

def q_record(s:readbuf,at:u64,q:mutbuf)->u64:
    put(q,0,getr(s,at+W_BYTES))
    put(q,8,getr(s,at+W_PTS))
    put(q,16,getr(s,at+W_SPACES))
    copy_bytes(q,s,32,at+WORD_HEADER,getr(s,at+W_BYTES))
    return 0

def events_init(e:mutbuf)->u64:
    fill_range(e,0,EVENT_HEADER,0)
    put(e,0,EVENT_MAGIC)
    put(e,8,EVENT_HEADER)
    put(e,24,EVENT_ROW)
    put(e,40,1)
    return 0

def pool_find(e:readbuf,p:readbuf,src:readbuf,begin:u64,n:u64)->u64:
    if n==0:
        return 0
    row=EVENT_HEADER
    while row<getr(e,8):
        field=208
        while field<=320:
            if getr(e,row+field+8)==n:
                start=getr(e,row+field)
                at=0
                same=1
                while at<n and same!=0:
                    if byte(p,start+at)!=byte(src,begin+at):
                        same=0
                    at=at+1
                if same!=0:
                    return start
            field=field+16
        row=row+EVENT_ROW
    return U64_MAX

def event_span(e:mutbuf,p:mutbuf,src:readbuf,field:u64,begin:u64,n:u64)->u64:
    used=getm(e,32)
    at=getm(e,8)-EVENT_ROW
    previous=pool_find(e,p,src,begin,n)
    if previous!=U64_MAX:
        put(e,at+field,previous)
        put(e,at+field+8,n)
        return 0
    if n>MAX_EXTENT-used or n>length(p)-used:
        return E_PROFILE
    put(e,at+field,used)
    put(e,at+field+8,n)
    copy_bytes(p,src,used,begin,n)
    put(e,32,used+n)
    return 0

def event_base(s:readbuf,slot:u64,e:mutbuf,p:mutbuf,kind:u64,pts:u64,outcome:u64,inner:u64)->u64:
    at=getm(e,8)
    if EVENT_ROW>length(e)-at or at>MAX_EXTENT-EVENT_ROW:
        return E_PROFILE
    fill_range(e,at,EVENT_ROW,0)
    put(e,8,at+EVENT_ROW)
    put(e,16,getm(e,16)+1)
    put(e,at,kind)
    put(e,at+8,getr(s,S_OWNER))
    put(e,at+16,getr(s,S_GENERATION))
    put(e,at+64,pts)
    put(e,at+72,outcome)
    put(e,at+192,inner)
    if kind==0 or kind==5:
        put(e,at+336,1)
    if kind==0 or kind==4:
        put(e,at+344,1)
    if inner!=0:
        put(e,at+200,pts)
    if kind==1 or kind==2:
        put(e,at+80,1)
        put(e,at+88,pts-minimum(pts,getr(s,S_BASELINE)))
    if kind!=5:
        put(e,at+32,1)
        put(e,at+40,getr(s,S_OWNER))
        put(e,at+48,getr(s,S_GENERATION))
        put(e,at+56,getr(s,slot+SL_ID))
        put(e,at+96,getr(s,slot+SL_TIMED_SPACES))
        return event_span(e,p,s,320,slot+SLOT_HEADER,getr(s,slot+SL_NAME))
    used=getm(e,32)
    if length(p)-used<8 or used>MAX_EXTENT-8:
        return E_PROFILE
    put(e,at+320,used)
    put(e,at+328,8)
    put(p,used,7305804402549220723)
    put(e,32,used+8)
    return 0

def promoted(s:readbuf,b:readbuf,slot:u64,e:mutbuf,p:mutbuf)->u64:
    rc=event_base(s,slot,e,p,0,getr(s,S_BASELINE),0,0)
    if rc!=0:
        return rc
    at=bank_locate(b,getr(s,slot+SL_ID))
    mb=at+32+getr(b,at+8)
    i=0
    while i<3:
        begin=getr(b,mb+16+i*16)
        stop=getr(b,mb+24+i*16)
        rc=event_span(e,p,b,208+i*16,mb+begin,stop-begin)
        if rc!=0:
            return rc
        i=i+1
    return 0

def skipped(s:readbuf,slot:u64,e:mutbuf,p:mutbuf,pts:u64,outcome:u64,inner:u64)->u64:
    rc=event_base(s,slot,e,p,4,pts,outcome,inner)
    if rc!=0:
        return rc
    pos=slot+SLOT_HEADER+getr(s,slot+SL_NAME)
    rc=event_span(e,p,s,224,pos,getr(s,slot+SL_DISPLAY))
    if rc!=0:
        return rc
    pos=pos+getr(s,slot+SL_DISPLAY)
    rc=event_span(e,p,s,240,pos,getr(s,slot+SL_ORIGINAL))
    if rc!=0:
        return rc
    if getr(s,slot+SL_DESTINATION_PRESENT)!=0:
        put(e,getm(e,8)-EVENT_ROW+360,1)
        return event_span(e,p,s,304,pos+getr(s,slot+SL_ORIGINAL),getr(s,slot+SL_DESTINATION))
    return 0

def completion_event(s:readbuf,slot:u64,t:readbuf,m:readbuf,e:mutbuf,p:mutbuf,pts:u64,outcome:u64)->u64:
    if getr(t,96)==0 and getr(t,128)==0:
        return 0
    rc=event_base(s,slot,e,p,choose(getr(t,160)==2,2,1),pts,outcome,1)
    if rc!=0:
        return rc
    at=getm(e,8)-EVENT_ROW
    done=getr(t,64) | map_complete(m,getr(m,160),getr(m,168))
    put(e,at+104,getr(s,S_APPEND))
    put(e,at+112,getr(s,slot+SL_WORD_SPACES))
    put(e,at+120,getr(t,160))
    put(e,at+128,done)
    put(e,at+136,getr(t,152))
    put(e,at+144,getr(t,16))
    put(e,at+152,getr(t,32))
    put(e,at+160,getr(m,176)+getr(m,168))
    put(e,at+168,getr(t,120))
    put(e,at+176,getr(t,136))
    put(e,at+184,getr(t,144))
    put(e,at+336,getr(t,88))
    put(e,at+344,getr(t,120))
    put(e,at+352,getr(t,104))
    i=0
    pos=256
    while i<3:
        present=getr(t,88+i*16)
        n=getr(t,96+i*16)
        if present!=0:
            field=choose(i==0,208,choose(i==1,256,240))
            rc=event_span(e,p,t,field,pos,n)
            if rc!=0:
                return rc
        pos=pos+n
        i=i+1
    if getr(t,152)==0 or getr(t,160)==2:
        rc=event_base(s,slot,e,p,3,pts,outcome,1)
        if rc!=0:
            return rc
        put(e,getm(e,8)-EVENT_ROW+120,getr(t,160))
        begin=getr(m,32)
        stop=getr(m,40)
        cut=char_at(m,begin,stop,getr(t,32))
        rc=event_span(e,p,m,224,begin,stop-begin)
        if rc!=0:
            return rc
        rc=event_span(e,p,m,272,begin,cut-begin)
        if rc!=0:
            return rc
        return event_span(e,p,m,288,cut,stop-cut)
    return 0

def restore(b:readbuf,key:u64,t:mutbuf,m:mutbuf)->u64:
    return errors(bank_unpack(b,key,t,m,bank_locate(b,key)))

def save(b:mutbuf,key:u64,t:readbuf,m:readbuf)->u64:
    return errors(bank_put(b,key,t,m,bank_locate(b,key)))

def remove(b:mutbuf,key:u64)->u64:
    return errors(bank_remove(b,key,bank_locate(b,key)))

def flush(s:mutbuf,e:mutbuf,p:mutbuf,pts:u64,outcome:u64,inner:u64)->u64:
    at=next_slot(s,getm(s,S_RECORDS),0)
    while at<getm(s,S_USED):
        if getm(s,at+SL_TYPE)==K_TRACKED:
            return refresh(s)
        rc=skipped(s,at,e,p,pts,outcome,inner)
        if rc!=0:
            return rc
        put(s,at+SL_TYPE,0)
        at=next_slot(s,at+getm(s,at),0)
    return refresh(s)

def route(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf)->u64:
    running=1
    while running!=0:
        slot=next_slot(s,getm(s,S_RECORDS),1)
        if slot==getm(s,S_USED):
            if getm(q,0)!=0:
                return enqueue(s,q,K_BUFFERED)
            return 0
        key=getm(s,slot+SL_ID)
        rc=restore(b,key,t,m)
        if rc!=0:
            return rc
        fits=map_belongs(m,q,32,32+getm(q,0))
        if fits==0:
            next=next_slot(s,slot+getm(s,slot),1)
            if next<getm(s,S_USED):
                rc=restore(b,getm(s,next+SL_ID),t,m)
                if rc!=0:
                    return rc
                fits=map_belongs(m,q,32,32+getm(q,0))
            if fits==0:
                return enqueue(s,q,K_BUFFERED)
            rc=restore(b,key,t,m)
            if rc!=0:
                return rc
        put(s,slot+SL_WORD_SPACES,getm(s,slot+SL_WORD_SPACES) | getm(q,16))
        rc=tracker_word(t,m,q,getm(s,S_GENERATION),0)
        if rc!=0:
            return tracker_problem(s,rc)
        rc=completion_event(s,slot,t,m,e,p,getm(q,8),0)
        if rc!=0:
            return rc
        done=getm(t,64) | map_complete(m,getm(m,160),getm(m,168))
        if done!=0:
            rc=remove(b,key)
            if rc!=0:
                return rc
            put(s,slot+SL_TYPE,0)
        else:
            rc=save(b,key,t,m)
            if rc!=0:
                return rc
        rc=flush(s,e,p,getm(q,8),0,1)
        if rc!=0:
            return rc
        if done!=0 and getm(t,104)!=0 and getm(t,112)!=0:
            put(q,0,getm(t,112))
            copy_bytes(q,t,32,256+getm(t,96),getm(t,112))
        else:
            running=0
    return 0

def replay(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf)->u64:
    stop=getm(s,S_USED)
    at=getm(s,S_RECORDS)
    while at<stop:
        if getm(s,at+8)==K_BUFFERED:
            put(s,at+8,K_REPLAY)
        at=at+getm(s,at)
    refresh(s)
    at=getm(s,S_RECORDS)
    while at<stop:
        if getm(s,at+8)==K_REPLAY:
            q_record(s,at,q)
            put(s,at+8,0)
            rc=route(s,b,t,m,q,e,p)
            if rc!=0:
                return rc
        at=at+getm(s,at)
    return 0

def pending(s:mutbuf,b:readbuf,e:mutbuf,p:mutbuf)->u64:
    at=getm(s,S_RECORDS)
    while at<getm(s,S_USED):
        if getm(s,at+8)==K_TRACKED and getm(s,at+SL_PENDING)!=0:
            rc=promoted(s,b,at,e,p)
            if rc!=0:
                return rc
            put(s,at+SL_PENDING,0)
        at=at+getm(s,at)
    return refresh(s)

def deliver_clock(s:mutbuf,e:readbuf,begin:u64)->u64:
    at=begin
    latest=getm(s,S_LAST)
    while at<getr(e,8):
        latest=maximum(latest,getr(e,at+64))
        at=at+EVENT_ROW
    put(s,S_LAST,latest)
    return 0

def register(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf,r:readbuf)->u64:
    synthesis=getr(r,40)
    display=getr(r,56)
    original=getr(r,72)
    name=getr(r,88)
    if synthesis>getm(s,L_TEXT) or display>getm(s,L_TEXT) or original>getm(s,L_TEXT):
        return E_TEXT_BYTES
    if name>128:
        return E_AGGREGATION_BYTES
    bytes=synthesis+display+original
    if getm(s,S_CORE_BYTES)+getm(s,S_ANCHOR_BYTES)+getm(s,S_BUFFERED_BYTES)+bytes+display>getm(s,L_PENDING_TEXT):
        return E_PENDING_TEXT
    begin=getr(r,48)
    if trim_lead(r,begin,begin+display,0)==begin+display:
        return 0
    if getm(s,S_SLOT_COUNT)>=getm(s,L_SLOTS)+1:
        return E_SLOTS
    if getm(s,S_CORE_BYTES)+bytes>getm(s,L_PENDING_TEXT):
        return E_PENDING_TEXT
    if synthesis>65536 or display>65536 or original>65536:
        return E_PROFILE
    if getm(s,L_LOOKAHEAD)>4096:
        rc=lookahead_profile(r,getr(r,32),synthesis)
        if rc!=0:
            return rc
    rc=tracker_new(s,r,t,m)
    if rc!=0:
        return tracker_problem(s,rc)
    key=getm(s,S_NEXT_SEGMENT)
    if key==U64_MAX:
        return E_IDENTITY_EXHAUSTED
    rc=reserve(s,SLOT_HEADER+name)
    if rc!=0:
        return rc
    slot=getm(s,S_USED)
    fill_range(s,slot,SLOT_HEADER,0)
    put(s,slot,SLOT_HEADER+name)
    put(s,slot+SL_TYPE,K_TRACKED)
    put(s,slot+SL_ID,key)
    put(s,slot+SL_TIMED_SPACES,getr(r,96))
    put(s,slot+SL_BYTES,bytes)
    put(s,slot+SL_DISPLAY,display)
    put(s,slot+SL_SYNTHESIS,synthesis)
    put(s,slot+SL_ORIGINAL,original)
    put(s,slot+SL_NAME,name)
    copy_bytes(s,r,slot+SLOT_HEADER,getr(r,80),name)
    put(s,S_USED,slot+SLOT_HEADER+name)
    put(s,S_NEXT_SEGMENT,key+1)
    rc=save(b,key,t,m)
    if rc!=0:
        return rc
    first=getm(e,8)
    if getm(s,S_BASELINE_PRESENT)!=0:
        rc=promoted(s,b,slot,e,p)
        if rc!=0:
            return rc
        rc=replay(s,b,t,m,q,e,p)
        if rc!=0:
            put(s,S_NEXT_SEGMENT,key)
            return rc
    rc=budget(s)
    if rc!=0:
        put(s,S_NEXT_SEGMENT,key)
        return rc
    if getm(s,S_BASELINE_PRESENT)==0:
        if getm(s,S_PENDING_COUNT)>=getm(s,L_PENDING_EVENTS):
            return E_PENDING_EVENTS
        if bytes>getm(s,L_PENDING_EVENT_BYTES)-getm(s,S_PENDING_BYTES):
            return E_PENDING_EVENT_BYTES
        put(s,slot+SL_PENDING,1)
        return refresh(s)
    return deliver_clock(s,e,first)

def skip(s:mutbuf,e:mutbuf,p:mutbuf,r:readbuf)->u64:
    name=getr(r,96)
    if name>128:
        return E_AGGREGATION_BYTES
    display=getr(r,40)
    original=getr(r,56)
    destination=choose(getr(r,64)!=0,getr(r,80),0)
    if display>getm(s,L_TEXT) or original>getm(s,L_TEXT) or destination>getm(s,L_TEXT):
        return E_TEXT_BYTES
    bytes=display+original+destination
    if getm(s,S_SLOT_COUNT)>=getm(s,L_SLOTS)+1:
        return E_SLOTS
    if getm(s,S_CORE_BYTES)+bytes>getm(s,L_PENDING_TEXT):
        return E_PENDING_TEXT
    key=getm(s,S_NEXT_SEGMENT)
    if key==U64_MAX:
        return E_IDENTITY_EXHAUSTED
    n=SLOT_HEADER+name+bytes
    rc=reserve(s,n)
    if rc!=0:
        return rc
    slot=getm(s,S_USED)
    fill_range(s,slot,SLOT_HEADER,0)
    put(s,slot,n)
    put(s,slot+SL_TYPE,K_SKIPPED)
    put(s,slot+SL_ID,key)
    put(s,slot+SL_TIMED_SPACES,getr(r,104))
    put(s,slot+SL_BYTES,bytes)
    put(s,slot+SL_DISPLAY,display)
    put(s,slot+SL_ORIGINAL,original)
    put(s,slot+SL_NAME,name)
    put(s,slot+SL_DESTINATION_PRESENT,getr(r,64))
    put(s,slot+SL_DESTINATION,destination)
    pos=slot+SLOT_HEADER
    copy_bytes(s,r,pos,getr(r,88),name)
    pos=pos+name
    copy_bytes(s,r,pos,getr(r,32),display)
    pos=pos+display
    copy_bytes(s,r,pos,getr(r,48),original)
    if destination!=0:
        copy_bytes(s,r,pos+original,getr(r,72),destination)
    put(s,S_USED,slot+n)
    put(s,S_NEXT_SEGMENT,key+1)
    first=getm(e,8)
    rc=flush(s,e,p,getm(s,S_BASELINE),0,0)
    if rc!=0:
        return rc
    rc=budget(s)
    if rc!=0:
        put(s,S_NEXT_SEGMENT,key)
        return rc
    if getm(s,S_BASELINE_PRESENT)!=0:
        return deliver_clock(s,e,first)
    return 0

def word(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf,r:readbuf)->u64:
    if getm(s,S_REPORTING)!=0:
        return E_WORDS_DISABLED
    rc=seconds(getr(r,48),q)
    if rc!=0:
        return rc
    n=getr(r,40)
    if n>getm(s,L_WORD):
        return E_WORD_BYTES
    if n>4096:
        return E_PROFILE
    put(q,0,n)
    put(q,16,getr(r,56))
    copy_bytes(q,r,32,getr(r,32),n)
    if getm(s,S_BASELINE_PRESENT)==0:
        return enqueue(s,q,K_EARLY)
    offset=getm(q,8)
    if offset>U64_MAX-getm(s,S_BASELINE):
        return E_TIMESTAMP_OVERFLOW
    pts=getm(s,S_BASELINE)+offset
    if pts==U64_MAX:
        return E_TIMESTAMP_OVERFLOW
    put(q,8,pts)
    first=getm(e,8)
    rc=route(s,b,t,m,q,e,p)
    if rc!=0:
        return rc
    rc=budget(s)
    if rc!=0:
        return rc
    put(s,S_LAST,maximum(getm(s,S_LAST),pts))
    return deliver_clock(s,e,first)

def start(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf,r:readbuf)->u64:
    if getm(s,S_BASELINE_PRESENT)!=0:
        return 0
    baseline=maximum(getr(r,32),getr(r,40))
    put(s,S_BASELINE_PRESENT,1)
    put(s,S_BASELINE,baseline)
    put(s,S_LAST,baseline)
    if baseline==U64_MAX:
        return E_TIMESTAMP_OVERFLOW
    stop=getm(s,S_USED)
    at=getm(s,S_RECORDS)
    while at<stop:
        if getm(s,at+8)==K_EARLY:
            if getm(s,at+W_PTS)>U64_MAX-baseline:
                return E_TIMESTAMP_OVERFLOW
        at=at+getm(s,at)
    rc=pending(s,b,e,p)
    if rc!=0:
        return rc
    at=getm(s,S_RECORDS)
    while at<stop:
        if getm(s,at+8)==K_EARLY:
            q_record(s,at,q)
            put(s,at+8,0)
            refresh(s)
            pts=baseline+getm(q,8)
            if pts==U64_MAX:
                return E_TIMESTAMP_OVERFLOW
            put(q,8,pts)
            first=getm(e,8)
            rc=route(s,b,t,m,q,e,p)
            if rc!=0:
                return rc
            rc=budget(s)
            if rc!=0:
                return rc
            put(s,S_LAST,maximum(getm(s,S_LAST),pts))
            deliver_clock(s,e,first)
        at=at+getm(s,at)
    return refresh(s)

def finish(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf,r:readbuf)->u64:
    if getm(s,S_BASELINE_PRESENT)==0:
        baseline=maximum(getr(r,32),getr(r,40))
        put(s,S_BASELINE_PRESENT,1)
        put(s,S_BASELINE,baseline)
        put(s,S_LAST,baseline)
        if baseline==U64_MAX:
            return E_TIMESTAMP_OVERFLOW
        at=getm(s,S_RECORDS)
        while at<getm(s,S_USED):
            if getm(s,at+8)==K_EARLY:
                put(s,at+8,0)
            at=at+getm(s,at)
        refresh(s)
    rc=pending(s,b,e,p)
    if rc!=0:
        return rc
    first=getm(e,8)
    at=getm(s,S_RECORDS)
    while at<getm(s,S_USED):
        if getm(s,at+8)==K_BUFFERED:
            rc=event_base(s,0,e,p,5,getm(s,at+W_PTS),1,1)
            if rc!=0:
                return rc
            rc=event_span(e,p,s,208,at+WORD_HEADER,getm(s,at+W_BYTES))
            if rc!=0:
                return rc
            put(s,at+8,0)
        at=at+getm(s,at)
    refresh(s)
    slot=next_slot(s,getm(s,S_RECORDS),1)
    while slot<getm(s,S_USED):
        key=getm(s,slot+SL_ID)
        rc=restore(b,key,t,m)
        if rc!=0:
            return rc
        put(q,0,0)
        rc=tracker_word(t,m,q,getm(s,S_GENERATION),1)
        if rc!=0:
            return tracker_problem(s,rc)
        rc=completion_event(s,slot,t,m,e,p,getm(s,S_LAST),1)
        if rc!=0:
            return rc
        rc=remove(b,key)
        if rc!=0:
            return rc
        put(s,slot+8,0)
        rc=flush(s,e,p,getm(s,S_LAST),1,1)
        if rc!=0:
            return rc
        slot=next_slot(s,slot+getm(s,slot),1)
    rc=flush(s,e,p,getm(s,S_LAST),1,1)
    if rc!=0:
        return rc
    rc=budget(s)
    if rc!=0:
        return rc
    deliver_clock(s,e,first)
    put(s,S_CLOSED,1)
    return 0

def tracker_packet(s:readbuf,r:readbuf,o:mutbuf)->u64:
    fill_range(o,0,136,0)
    put(o,0,827346259)
    put(o,16,1)
    i=0
    while i<6:
        put(o,24+i*8,effective_limit(i,getr(s,L_TEXT+i*8)))
        i=i+1
    pos=136
    i=0
    while i<3:
        n=getr(r,40+i*16)
        put(o,72+i*16,pos)
        put(o,80+i*16,n)
        copy_bytes(o,r,pos,getr(r,32+i*16),n)
        pos=pos+n
        i=i+1
    return 0

def run(s:mutbuf,b:mutbuf,t:mutbuf,m:mutbuf,q:mutbuf,e:mutbuf,p:mutbuf,r:readbuf)->u64:
    op=getr(r,16)
    if op<=6 and getm(s,S_CLOSED)!=0:
        return E_CLOSED
    if op==1:
        return register(s,b,t,m,q,e,p,r)
    if op==2:
        return skip(s,e,p,r)
    if op==3:
        return word(s,b,t,m,q,e,p,r)
    if op==4:
        return start(s,b,t,m,q,e,p,r)
    if op==5:
        return finish(s,b,t,m,q,e,p,r)
    if op==7:
        return cancel(s,b)
    if op==8 and getm(s,S_LAST)==U64_MAX:
        return E_TIMESTAMP_OVERFLOW
    return 0

def cross(s:readbuf,b:readbuf,m:readbuf,i:readbuf)->u64:
    if getr(s,S_OWNER)!=getr(m,24) or getr(s,S_GENERATION)!=getr(m,32) or getr(m,40)!=0:
        return E_STATE
    if getr(s,S_MAX_ANCHORS)!=getr(m,48) or getr(s,S_APPEND)!=getr(m,56):
        return E_STATE
    if getr(i,24)<=getr(s,S_OWNER):
        return E_IDENTITY
    n=getr(s,S_CONTEXT_LENGTH)
    if n!=getr(m,72):
        return E_STATE
    at=0
    while at<n:
        if byte(s,STATE_HEADER+at)!=byte(m,getr(m,64)+at):
            return E_STATE
        at=at+1
    at=getr(m,80)
    stop=getr(m,8)
    while at<stop:
        if getr(m,at+16)>=getr(s,S_NEXT_SEGMENT):
            return E_STATE
        at=at+40
    if getr(s,S_USED)+getr(b,8)+getr(m,8)+80>MAX_EXTENT:
        return E_PROFILE
    return 0

def frames_init(f:mutbuf)->u64:
    fill_range(f,0,64,0)
    put(f,0,826687828)
    put(f,8,64)
    put(f,24,320)
    put(f,48,1)
    return 0

def frame_error(rc:u64)->u64:
    if rc==2147490052:
        return E_ALLOC
    if rc==2147490051:
        return E_SMALL
    if rc==2147490053:
        return E_PROFILE
    if rc>=2147490049 and rc<=2147490054:
        return E_STATE
    return rc
