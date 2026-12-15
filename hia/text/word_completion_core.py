from __future__ import annotations
# Authoring-only typed program; checked-in HIA is the production implementation.

def valid(t:readbuf,m:readbuf)->u64:
    if length(t)<TRACKER_BYTES or getr(t,0)!=TRACKER_MAGIC:
        return E_STATE
    rc=state_valid(m)
    if rc!=0:
        return rc
    used=getr(t,8)
    if used<256 or used>TRACKER_BYTES:
        return E_STATE
    i=24
    while i<=120:
        if i==24 or i==64 or i==72 or i==80 or i==88 or i==104 or i==120:
            if getr(t,i)>1:
                return E_STATE
        i=i+8
    if getr(t,32)>getr(m,144) or getr(t,40)>getr(m,152) or getr(t,48)>getr(m,152) or getr(t,56)>getr(m,152):
        return E_STATE
    if getr(t,96)>65536 or getr(t,112)>getr(m,104) or getr(t,128)>65536:
        return E_STATE
    if used!=256+getr(t,96)+getr(t,112)+getr(t,128):
        return E_STATE
    i=88
    while i<=120:
        if getr(t,i)>getr(t,80) or (getr(t,i)==0 and getr(t,i+8)!=0):
            return E_STATE
        i=i+16
    if getr(t,120)>getr(t,24) or getr(t,136)>getr(t,144) or getr(t,144)>getr(m,152):
        return E_STATE
    if getr(t,120)==0 and (getr(t,136)!=0 or getr(t,144)!=0):
        return E_STATE
    if getr(t,152)>1 or getr(t,160)>3:
        return E_STATE
    if getr(t,80)==0 and (used!=256 or getr(t,152)!=0 or getr(t,160)!=0):
        return E_STATE
    i=96
    at_byte=256
    while i<=128:
        end_byte=at_byte+getr(t,i)
        if valid_utf8(t,at_byte,end_byte)!=0:
            return E_STATE
        at_byte=end_byte
        i=i+16
    return 0

def snapshot(t:readbuf,m:readbuf,o:mutbuf,emit:u64)->u64:
    own=getr(t,8)-256
    user=at(m,getr(m,32),getr(m,40),getr(t,32))
    raw=getr(m,176)+getr(m,168)
    tts=at(m,getr(m,16),getr(m,24),raw)
    llm=at(m,getr(m,48),getr(m,56),getr(t,48))
    needed=256+own+getr(m,40)-getr(m,32)+getr(m,24)-getr(m,16)
    if getr(t,24)!=0:
        needed=needed+getr(m,56)-getr(m,48)
    if emit==0:
        return needed
    fill_range(o,0,256,0)
    iscomplete=getr(t,64) | complete(m,getr(m,160),getr(m,168))
    put(o,0,SNAPSHOT_MAGIC)
    put(o,8,needed)
    put(o,16,getr(t,16))
    put(o,24,iscomplete)
    put(o,32,getr(t,72))
    put(o,40,getr(t,80))
    i=88
    while i<=144:
        put(o,i-40,getr(t,i))
        i=i+8
    if getr(t,80)!=0:
        put(o,112,getr(t,32))
        put(o,120,raw)
        put(o,128,iscomplete)
        put(o,136,getr(t,152))
        put(o,144,getr(t,160))
    put(o,152,getr(t,24))
    put(o,160,user-getr(m,32))
    put(o,168,getr(m,40)-user)
    put(o,176,tts-getr(m,16))
    put(o,184,getr(m,24)-tts)
    if getr(t,24)!=0:
        put(o,192,llm-getr(m,48))
        put(o,200,getr(m,56)-llm)
    i=32
    while i<=64:
        put(o,176+i,getr(t,i))
        i=i+8
    put(o,248,1)
    copy_range(o,t,256,256,own)
    pos=256+own
    copy_range(o,m,pos,getr(m,32),getr(m,40)-getr(m,32))
    pos=pos+getr(m,40)-getr(m,32)
    copy_range(o,m,pos,getr(m,16),getr(m,24)-getr(m,16))
    pos=pos+getr(m,24)-getr(m,16)
    if getr(t,24)!=0:
        copy_range(o,m,pos,getr(m,48),getr(m,56)-getr(m,48))
    return needed

def prepare(t:readbuf,m:readbuf,q:readbuf,generation:u64,op:u64,present:u64)->u64:
    status=valid(t,m)
    if status!=0:
        return status
    if generation!=getr(t,16):
        return E_STALE
    if present>1:
        return E_ARGUMENT
    if op==0 or present!=0:
        if valid_utf8(q,0,length(q))!=0:
            return E_UTF8
        if length(q)>getr(m,104):
            return E_WORD
    if op==0:
        matched=belongs(m,q,0,length(q))
        if getr(t,64)!=0 or getr(m,176)+getr(m,168)>=getr(m,136):
            return 2
        if matched!=0:
            return 0
    if getr(t,64)!=0:
        return 2
    return 1

def update(t:mutbuf,m:readbuf,q:readbuf,mode:u64,present:u64,raw_before:u64)->u64:
    fill_range(t,80,TRACKER_BYTES-80,0)
    put(t,80,1)
    put(t,160,3)
    pos=256
    source=0
    source_end=0
    transformed=intransform(m,getr(m,160),getr(m,168))
    iscomplete=complete(m,getr(m,160),getr(m,168))
    if mode==0:
        a=at(m,getr(m,16),getr(m,24),raw_before)
        b=at(m,getr(m,16),getr(m,24),getr(m,176)+getr(m,168))
        scan=a
        scan_mode=scanmode(m,a,b,3)
        alnums=0
        while scan<b:
            pair=nextcp(m,scan,b,scan_mode)
            cp=pair & 4294967295
            if cp!=4294967295 and (klass(cp) & 3)!=0:
                alnums=alnums+1
            scan=pair >> 32
        skipped=alnums>count(q,0,length(q),2)
        put(t,88,1)
        if skipped:
            a=lead(m,a,b,0)
            b=trimend(m,a,b,0,8)
            copy_range(t,m,pos,a,b-a)
            pos=pos+b-a
        else:
            end=count(q,0,length(q),0)-count(m,getr(m,256),getr(m,256)+getr(m,224),0)
            head=0
            if getm(t,24)!=0:
                head=getr(m,232)
            a=at(q,0,length(q),minimum(head,end))
            b=at(q,0,length(q),end)
            a=lead(q,a,b,0)
            b=trimend(q,a,b,0,8)
            copy_range(t,q,pos,a,b-a)
            pos=pos+b-a
        put(t,96,pos-256)
        if getr(m,224)!=0:
            a=getr(m,256)
            b=a+getr(m,224)
            a=lead(m,a,b,0)
            b=trimend(m,a,b,0,8)
            put(t,104,1)
            put(t,112,b-a)
            copy_range(t,m,pos,a,b-a)
            pos=pos+b-a
        llm_before=getm(t,40)
        reconstructed_before=getm(t,48)
        put(t,32,getr(m,184))
        put(t,40,getr(m,192))
        put(t,48,getr(m,200))
        if getm(t,24)!=0:
            if iscomplete!=0:
                put(t,40,getr(m,152))
                put(t,48,getr(m,152))
                source=1
                source_end=getr(m,152)
            else:
                if transformed==0:
                    source=1
                    if getm(t,48)==reconstructed_before and getm(t,40)==llm_before and getr(m,208)==18446744073709551615:
                        a=at(m,getr(m,48),getr(m,56),getm(t,40))
                        b=lead(m,a,getr(m,56),0)
                        start=getm(t,40)+count(m,a,b,0)
                        e=lead(m,b,getr(m,56),4)
                        symbols=count(m,b,e,0)
                        if symbols!=0:
                            put(t,40,start+minimum(count(q,0,length(q),0),symbols))
                        source_end=getm(t,40)
                    else:
                        source_end=maximum(getm(t,40),llm_before)
        if iscomplete!=0:
            put(t,32,getr(m,144))
        put(t,160,0)
        if skipped or getr(m,240)!=0:
            put(t,72,1)
            put(t,160,1)
    if mode==1:
        a=at(m,getr(m,16),getr(m,24),getr(m,176)+getr(m,168))
        b=getr(m,24)
        a=lead(m,a,b,0)
        b=trimend(m,a,b,0,8)
        put(t,88,1)
        put(t,96,b-a)
        copy_range(t,m,pos,a,b-a)
        pos=pos+b-a
        if b!=a:
            put(t,72,1)
        if present!=0:
            a=lead(q,0,length(q),0)
            b=trimend(q,a,length(q),0,8)
            put(t,104,1)
            put(t,112,b-a)
            copy_range(t,q,pos,a,b-a)
            pos=pos+b-a
        source=getm(t,24)
        source_end=getr(m,152)
        put(t,32,getr(m,144))
        put(t,40,getr(m,152))
        put(t,48,getr(m,152))
        put(t,64,1)
        put(t,160,2)
    suppress=transformed
    if getm(t,24)!=0:
        suppress=1
    if source!=0:
        start=getm(t,56)
        source_end=maximum(source_end,start)
        put(t,56,source_end)
        put(t,120,1)
        put(t,136,start)
        put(t,144,source_end)
        a=at(m,getr(m,48),getr(m,56),start)
        b=at(m,getr(m,48),getr(m,56),source_end)
        put(t,128,b-a)
        copy_range(t,m,pos,a,b-a)
        pos=pos+b-a
        if lead(m,a,b,0)<b:
            suppress=transformed
    put(t,152,suppress)
    put(t,8,pos)
    return 0

def initialize(t:mutbuf,generation:u64,has_llm:u64)->u64:
    fill_range(t,0,TRACKER_BYTES,0)
    put(t,0,TRACKER_MAGIC)
    put(t,8,256)
    put(t,16,generation)
    put(t,24,has_llm)
    return 0

def packet(p:readbuf,display:u64,w:mutbuf,emit:u64)->u64:
    if length(p)<136 or getr(p,0)!=INPUT_MAGIC or getr(p,8)!=0 or getr(p,16)>1 or getr(p,128)!=0 or display>1:
        return E_ARGUMENT
    if getr(p,24)>65536 or getr(p,32)>4096 or getr(p,40)>4096 or getr(p,48)>4096 or getr(p,56)>4000000 or getr(p,64)>4096:
        return E_PROFILE
    i=72
    while i<120:
        present=1
        if i==88:
            present=display
        if i==104:
            present=getr(p,16)
        if present!=0:
            b=getr(p,i)
            n=getr(p,i+8)
            if range_ok(p,b,n)==0:
                return E_ARGUMENT
            if valid_utf8(p,b,b+n)!=0:
                return E_UTF8
            if n>getr(p,24):
                return E_TEXT
        i=i+16
    if emit==0:
        return 0
    copy_range(w,p,0,0,136)
    put(w,120,0)
    put(w,128,0)
    pos=136
    i=72
    while i<120:
        b=getr(p,i)
        n=getr(p,i+8)
        put(w,i,pos)
        if i==88 and display==0:
            b=getr(p,72)
            e=b+getr(p,80)
            mode=scanmode(p,b,e,4)
            begin=pos
            while b<e:
                pair=nextcp(p,b,e,mode)
                nx=pair >> 32
                cp=pair & 4294967295
                if cp!=4294967295:
                    width=1
                    if cp>=128:
                        width=2
                    if cp>=2048:
                        width=3
                    if cp>=65536:
                        width=4
                    copy_range(w,p,pos,nx-width,width)
                    pos=pos+width
                b=nx
            n=pos-begin
        else:
            if i==104 and getr(p,16)==0:
                n=0
                b=0
            copy_range(w,p,pos,b,n)
            pos=pos+n
        put(w,i+8,n)
        i=i+16
    return 0
