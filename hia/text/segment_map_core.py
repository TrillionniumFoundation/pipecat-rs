from __future__ import annotations
# Authoring-only typed program: compiled into checked-in HIA; never executed for production.

def getr(p:readbuf,i:u64)->u64:
    v=0
    j=0
    while j<8:
        v=v | (byte(p,i+j) << (j*8))
        j=j+1
    return v

def getm(p:mutbuf,i:u64)->u64:
    v=0
    j=0
    while j<8:
        v=v | (byte(p,i+j) << (j*8))
        j=j+1
    return v

def put(p:mutbuf,i:u64,v:u64)->u64:
    j=0
    while j<8:
        store(p,i+j,(v >> (j*8)) & 255)
        j=j+1
    return 0

def minimum(a:u64,b:u64)->u64:
    return choose(a<b,a,b)

def maximum(a:u64,b:u64)->u64:
    return choose(a>b,a,b)

def tag(p:readbuf,i:u64,e:u64)->u64:
    while i<e:
        if byte(p,i)==62:
            return i+1
        i=i+1
    return e+1

def scanmode(p:readbuf,b:u64,e:u64,mode:u64)->u64:
    if mode<2 or mode>4:
        return mode
    i=e
    while i>b:
        i=i-1
        if byte(p,i)==62:
            return mode | ((i+1) << 3)
    return mode

def nextcp(p:readbuf,i:u64,e:u64,mode:u64)->u64:
    last=mode >> 3
    mode=mode & 7
    while i<e:
        raw=decode(p,i)
        cp=raw & 4294967295
        nx=raw >> 32
        if cp==60 and (mode==2 or mode==3 or mode==4):
            close=e+1
            if i<last:
                close=tag(p,nx,e)
            if close<=e and (mode==3 or close>i+2):
                i=close
            else:
                if mode==3:
                    return (e << 32) | 4294967295
                if mode==2:
                    i=nx
                else:
                    return raw
        else:
            if mode==1 or mode==2:
                cp=fold(cp,mode)
            if cp!=4294967295:
                return (nx << 32) | cp
            i=nx
    return (e << 32) | 4294967295

def count(p:readbuf,b:u64,e:u64,mode:u64)->u64:
    mode=scanmode(p,b,e,mode)
    n=0
    while b<e:
        pair=nextcp(p,b,e,mode)
        b=pair >> 32
        if (pair & 4294967295)!=4294967295:
            n=n+1
    return n

def at(p:readbuf,b:u64,e:u64,n:u64)->u64:
    while n>0 and b<e:
        b=decode(p,b) >> 32
        n=n-1
    return b

def equal(p:readbuf,a:u64,ae:u64,am:u64,q:readbuf,b:u64,be:u64,bm:u64)->u64:
    am=scanmode(p,a,ae,am)
    bm=scanmode(q,b,be,bm)
    while True:
        x=nextcp(p,a,ae,am)
        y=nextcp(q,b,be,bm)
        xc=x & 4294967295
        yc=y & 4294967295
        if xc!=yc:
            return 0
        if xc==4294967295:
            return 1
        a=x >> 32
        b=y >> 32
    return 1

def compare(p:readbuf,a:u64,ae:u64,b:u64,be:u64)->u64:
    while a<ae and b<be:
        x=byte(p,a)
        y=byte(p,b)
        if x!=y:
            return choose(x<y,1,2)
        a=a+1
        b=b+1
    return choose(a<ae,2,choose(b<be,1,0))

def has(p:readbuf,b:u64,e:u64)->u64:
    mode=scanmode(p,b,e,4)
    while b<e:
        pair=nextcp(p,b,e,mode)
        cp=pair & 4294967295
        if cp!=4294967295:
            if (klass(cp) & 3)!=0:
                return 1
        b=pair >> 32
    return 0

def lead(p:readbuf,b:u64,e:u64,what:u64)->u64:
    while b<e:
        pair=decode(p,b)
        cp=pair & 4294967295
        k=klass(cp)
        yes=(k & 8)!=0
        if what==1:
            yes=(k & 3)==0 and cp!=60
        if what==2:
            yes=(k & 11)==0
        if what==3:
            yes=(k & 12)!=0
        if what==4:
            yes=(k & 11)==0 and cp!=60
        if not yes:
            return b
        b=pair >> 32
    return b

def trimend(p:readbuf,b:u64,e:u64,mode:u64,mask:u64)->u64:
    mode=scanmode(p,b,e,mode)
    last=b
    while b<e:
        pair=nextcp(p,b,e,mode)
        cp=pair & 4294967295
        b=pair >> 32
        if cp!=4294967295:
            if (klass(cp) & mask)==0:
                last=b
    return last

def dropone(p:readbuf,b:u64,e:u64,mode:u64)->u64:
    mode=scanmode(p,b,e,mode)
    last=b
    previous=b
    while b<e:
        pair=nextcp(p,b,e,mode)
        if (pair & 4294967295)!=4294967295:
            previous=last
            last=pair >> 32
        b=pair >> 32
    return previous

def words(p:readbuf,b:u64,e:u64)->u64:
    n=0
    was=False
    while b<e:
        pair=decode(p,b)
        isword=(klass(pair & 4294967295) & 8)==0
        if isword and not was:
            n=n+1
        was=isword
        b=pair >> 32
    return n

def transformed(p:readbuf,a:u64,ae:u64,b:u64,be:u64)->u64:
    if equal(p,b,be,0,p,b,be,4)==0:
        return 1
    if equal(p,a,ae,2,p,b,be,2)==0:
        return 1
    return choose(words(p,a,ae)!=words(p,b,be),1,0)

def advance(p:readbuf,b:u64,e:u64,pos:u64,n:u64,alnum:u64)->u64:
    i=at(p,b,e,pos)
    no_close=0
    while n>0 and i<e:
        pair=decode(p,i)
        cp=pair & 4294967295
        nx=pair >> 32
        if cp==60:
            close=e+1
            if no_close==0:
                close=tag(p,nx,e)
            if close<=e:
                pos=pos+count(p,i,close,0)
                i=close
            else:
                no_close=1
                pos=pos+1
                i=nx
        else:
            pos=pos+1
            i=nx
            if alnum==0 or (klass(cp) & 3)!=0:
                n=n-1
    if alnum!=0:
        scanning=1
        while scanning!=0 and i<e:
            pair=decode(p,i)
            cp=pair & 4294967295
            if (klass(cp) & 11)!=0 or cp==60:
                scanning=0
            else:
                i=pair >> 32
                pos=pos+1
    return pos

def prefix(p:readbuf,a:u64,ae:u64,q:readbuf,b:u64,be:u64,mode:u64,boundary:u64,cross:u64)->u64:
    pm=scanmode(p,a,ae,mode)
    qm=scanmode(q,b,be,mode)
    n=0
    while True:
        x=nextcp(p,a,ae,pm)
        y=nextcp(q,b,be,qm)
        xc=x & 4294967295
        yc=y & 4294967295
        if yc==4294967295:
            if n==0:
                return 4
            if boundary!=0 and xc!=4294967295:
                if (klass(xc) & 3)!=0:
                    return 4
            return n << 3
        if xc==4294967295:
            if cross!=0 and n>0:
                return 1 | (n << 23)
            return 4
        if xc!=yc:
            return 4
        n=n+1
        a=x >> 32
        b=y >> 32
    return 4

def variants(p:readbuf,base:u64,e:u64,q:readbuf,b:u64,be:u64,mode:u64,c1:u64,c2:u64,nc:u64,cross:u64)->u64:
    stripped=trimend(q,b,be,mode,4)
    nvars=1
    if count(q,b,stripped,mode)!=count(q,b,be,mode):
        nvars=3
    v=0
    while v<nvars:
        ve=be
        if v==1:
            ve=dropone(q,b,be,mode)
        if v==2:
            ve=stripped
        c=0
        while c<nc:
            start=base
            if c==1:
                start=c1
            if c==2:
                start=c2
            result=prefix(p,start,e,q,b,ve,mode,choose(mode==1,1,0),cross)
            if result!=4:
                if (result & 7)==0:
                    result=result+(count(p,base,start,0) << 3)
                return result
            c=c+1
        v=v+1
    return 4

def rawclean(p:readbuf,b:u64,e:u64,n:u64)->u64:
    mode=scanmode(p,b,e,3)
    begin=b
    while n>0 and b<e:
        pair=nextcp(p,b,e,mode)
        b=pair >> 32
        if (pair & 4294967295)==4294967295:
            return count(p,begin,e,0)
        n=n-1
    return count(p,begin,b,0)

def classify(p:readbuf,b:u64,e:u64,q:readbuf,wb:u64,we:u64,look:u64)->u64:
    ws=lead(p,b,e,0)
    non=lead(p,b,e,1)
    result=variants(p,b,e,q,wb,we,0,ws,non,3,1)
    if result!=4:
        return result
    result=variants(p,b,e,q,wb,we,1,ws,non,3,1)
    if result!=4:
        return result
    result=variants(p,ws,e,q,wb,we,3,ws,ws,1,0)
    if result!=4:
        return (count(p,b,ws,0)+rawclean(p,ws,e,result >> 3)) << 3
    less=0
    i=b
    while i<e:
        if byte(p,i)==60:
            less=1
        i=i+1
    if less==0:
        i=b
        previous=False
        starts=0
        taken=0
        while i<e and taken<look:
            pair=decode(p,i)
            alnum=(klass(pair & 4294967295) & 3)!=0
            if alnum and not previous:
                if starts!=0:
                    found=variants(p,i,e,q,wb,we,1,i,i,1,1)
                    if (found & 7)==0:
                        return found+(count(p,b,i,0) << 3)+(1 << 43)
                    taken=taken+1
                starts=starts+1
            previous=alnum
            i=pair >> 32
    if has(p,b,e)==0:
        return 2
    stop=lead(p,ws,e,2)
    return 3 | (count(p,b,stop,0) << 3)

def pending(p:readbuf,b:u64,e:u64)->u64:
    mode=scanmode(p,b,e,4)
    pair=nextcp(p,b,e,mode)
    cp=pair & 4294967295
    if cp==4294967295:
        return 0
    if (klass(cp) & 8)==0:
        return 0
    b=pair >> 32
    while b<e:
        pair=nextcp(p,b,e,mode)
        cp=pair & 4294967295
        if cp==4294967295:
            return 0
        if (klass(cp) & 8)==0:
            return choose((klass(cp) & 4)!=0,1,0)
        b=pair >> 32
    return 0

def complete(s:readbuf,idx:u64,pos:u64)->u64:
    n=getr(s,72)
    if idx>=n:
        return 1
    row=getr(s,64)+idx*80
    b=at(s,getr(s,row+16),getr(s,row+24),pos)
    if has(s,b,getr(s,row+24))!=0 or pending(s,b,getr(s,row+24))!=0:
        return 0
    idx=idx+1
    while idx<n:
        row=getr(s,64)+idx*80
        if has(s,getr(s,row+16),getr(s,row+24))!=0:
            return 0
        idx=idx+1
    return 1

def intransform(s:readbuf,idx:u64,pos:u64)->u64:
    if idx>=getr(s,72) or pos==0:
        return 0
    return getr(s,getr(s,64)+idx*80+48)

def symbol(s:readbuf,q:readbuf,b:u64,e:u64)->u64:
    begin=getr(s,16)
    end=getr(s,24)
    pos=getr(s,176)+getr(s,168)
    i=at(s,begin,end,pos)
    # Find the preceding scalar by a bounded forward scan, retaining the last
    # barrier. This avoids UTF-8 backward decoding and preserves raw indices.
    scan=begin
    start=begin
    while scan<i:
        pair=decode(s,scan)
        cp=pair & 4294967295
        scan=pair >> 32
        if (klass(cp) & 11)!=0 or cp==62:
            start=scan
    scan=start
    while scan<=end:
        if prefix(s,scan,end,q,b,e,0,0,0)!=4:
            return 1
        if scan==end:
            scan=end+1
        else:
            scan=decode(s,scan) >> 32
    if getr(s,160)>=getr(s,72):
        return 0
    i=lead(s,i,end,0)
    if i>=end:
        return 0
    return choose((klass(decode(s,i) & 4294967295) & 3)==0,1,0)

def belongs(s:readbuf,q:readbuf,b:u64,e:u64)->u64:
    if b==e:
        return 1
    idx=getr(s,160)
    pos=getr(s,168)
    last=4
    word=b
    while word<e and idx<getr(s,72):
        row=getr(s,64)+idx*80
        result=classify(s,at(s,getr(s,row+16),getr(s,row+24),pos),getr(s,row+24),q,word,e,getr(s,120))
        last=result & 7
        if last==0 or last==3:
            word=e
        else:
            word=at(q,word,e,(result >> 23) & 1048575)
            idx=idx+1
            pos=0
    if getr(s,160)<getr(s,72) and last!=3:
        return 1
    if has(q,b,e)==0:
        return symbol(s,q,b,e)
    return 0

def cursor(s:readbuf,w:mutbuf,row:u64,newpos:u64)->u64:
    idx=getm(w,160)
    oldpos=getm(w,168)
    if getr(s,row+48)!=0:
        tailpos=at(s,getr(s,row+16),getr(s,row+24),newpos)
        if has(s,tailpos,getr(s,row+24))==0:
            newpos=getr(s,row+64)
    else:
        begin=at(s,getr(s,row+16),getr(s,row+24),oldpos)
        end=at(s,getr(s,row+16),getr(s,row+24),newpos)
        n=count(s,begin,end,2)
        same=equal(s,getr(s,row),getr(s,row+8),0,s,getr(s,row+16),getr(s,row+24),0)
        user=getm(w,184)
        if n>0:
            user=advance(s,getr(s,32),getr(s,40),user,n,1)
        else:
            if same!=0:
                trim=trimend(s,getr(s,row+16),end,0,8)
                user=getr(s,row+32)+count(s,getr(s,row+16),trim,0)
        put(w,184,minimum(user,getr(s,row+40)))
        attributed=advance(s,getr(s,48),getr(s,56),getm(w,192),n,1)
        reported=advance(s,getr(s,48),getr(s,56),getm(w,200),count(s,begin,end,0),0)
        if same==0 or getr(s,128)==0:
            reported=minimum(reported,attributed)
        put(w,200,reported)
        put(w,192,maximum(attributed,reported))
    put(w,168,newpos)
    if newpos>=getr(s,row+64):
        if getr(s,row+48)!=0:
            put(w,184,getr(s,row+40))
            pos=advance(s,getr(s,48),getr(s,56),getm(w,192),getr(s,row+56),1)
            put(w,192,pos)
            put(w,200,pos)
        put(w,208,idx)
        put(w,160,idx+1)
        put(w,176,getm(w,176)+getr(s,row+64))
        put(w,168,0)
    return 0

def duplicate(s:readbuf,q:readbuf,b:u64,e:u64)->u64:
    end=lead(q,b,e,3)
    if end==e:
        return 0
    start=lead(q,b,end,0)
    stop=trimend(q,start,end,0,8)
    n=count(q,start,stop,0)
    pos=getr(s,192)
    if n==0 or pos<n:
        return 0
    a=at(s,getr(s,48),getr(s,56),pos-n)
    z=at(s,a,getr(s,56),n)
    if equal(s,a,z,0,q,start,stop,0)==0:
        return 0
    return count(q,b,end,0)

def advance_impl(s:readbuf,q:readbuf,w:mutbuf)->u64:
    copy_range(w,s,0,0,288)
    put(w,208,18446744073709551615)
    put(w,224,0)
    put(w,232,0)
    put(w,240,0)
    n=length(q)
    if n==0:
        return 0
    put(w,232,duplicate(s,q,0,n))
    b=0
    running=1
    while b<n and getm(w,160)<getr(s,72) and running!=0:
        row=getr(s,64)+getm(w,160)*80
        start=at(s,getr(s,row+16),getr(s,row+24),getm(w,168))
        hop=classify(s,start,getr(s,row+24),q,b,n,getr(s,120))
        put(w,240,getm(w,240) | ((hop >> 43) & 1))
        kind=hop & 7
        newpos=getr(s,row+64)
        if kind==0 or kind==3:
            newpos=getm(w,168)+((hop >> 3) & 1048575)
        cursor(s,w,row,newpos)
        if kind==0 or kind==3:
            b=n
            running=0
        else:
            b=at(q,b,n,(hop >> 23) & 1048575)
    if b<n:
        put(w,224,n-b)
        copy_range(w,q,288,b,n-b)
    return 0

def commit(s:mutbuf,w:readbuf)->u64:
    copy_range(s,w,160,160,88)
    n=getr(w,224)
    fill_range(s,getr(w,256),getr(w,104),0)
    copy_range(s,w,getr(w,256),288,n)
    return 0

def snapshot_size(s:readbuf)->u64:
    n=128+(getr(s,24)-getr(s,16))+(getr(s,40)-getr(s,32))+(getr(s,56)-getr(s,48))+getr(s,224)
    i=0
    while i<getr(s,72):
        row=getr(s,64)+i*80
        n=n+56+(getr(s,row+8)-getr(s,row))+(getr(s,row+24)-getr(s,row+16))
        i=i+1
    return n

def snapshot(s:readbuf,o:mutbuf)->u64:
    put(o,0,getr(s,176)+getr(s,168))
    put(o,8,getr(s,184))
    put(o,16,getr(s,192))
    put(o,24,getr(s,200))
    put(o,32,getr(s,208))
    put(o,40,choose(getr(s,224)!=0,1,0))
    put(o,48,getr(s,224))
    put(o,56,getr(s,232))
    put(o,64,getr(s,240))
    put(o,72,intransform(s,getr(s,160),getr(s,168)))
    put(o,80,complete(s,getr(s,160),getr(s,168)))
    put(o,88,getr(s,72))
    put(o,96,getr(s,24)-getr(s,16))
    put(o,104,getr(s,40)-getr(s,32))
    put(o,112,getr(s,56)-getr(s,48))
    put(o,120,1)
    pos=128
    i=16
    while i<64:
        n=getr(s,i+8)-getr(s,i)
        copy_range(o,s,pos,getr(s,i),n)
        pos=pos+n
        i=i+16
    i=0
    while i<getr(s,72):
        row=getr(s,64)+i*80
        put(o,pos,getr(s,row+32))
        put(o,pos+8,getr(s,row+40))
        put(o,pos+16,getr(s,row+48))
        put(o,pos+24,getr(s,row+72))
        put(o,pos+32,getr(s,row+56))
        a=getr(s,row)
        an=getr(s,row+8)-a
        b=getr(s,row+16)
        bn=getr(s,row+24)-b
        put(o,pos+40,an)
        put(o,pos+48,bn)
        pos=pos+56
        copy_range(o,s,pos,a,an)
        pos=pos+an
        copy_range(o,s,pos,b,bn)
        pos=pos+bn
        i=i+1
    n=getr(s,224)
    copy_range(o,s,pos,getr(s,256),n)
    return pos+n

def range_ok(p:readbuf,b:u64,n:u64)->u64:
    if b>length(p):
        return 0
    return choose(n<=length(p)-b,1,0)

def state_valid(s:readbuf)->u64:
    if length(s)<288:
        return E_STATE
    if getr(s,0)!=STATE_MAGIC:
        return E_STATE
    used=getr(s,8)
    if used>length(s) or used>1048576:
        return E_STATE
    if getr(s,16)!=288 or getr(s,32)!=getr(s,24) or getr(s,48)!=getr(s,40):
        return E_STATE
    if getr(s,24)<288 or getr(s,40)<getr(s,32) or getr(s,56)<getr(s,48):
        return E_STATE
    if getr(s,56)>used or getr(s,64)!=((getr(s,56)+7) & 18446744073709551608):
        return E_STATE
    if getr(s,72)>4096 or getr(s,72)>getr(s,96):
        return E_STATE
    if getr(s,104)==0 or getr(s,104)>4096 or getr(s,120)>4096:
        return E_STATE
    if getr(s,256)!=getr(s,64)+getr(s,72)*80 or used!=getr(s,256)+getr(s,104):
        return E_STATE
    i=16
    while i<64:
        b=getr(s,i)
        e=getr(s,i+8)
        if e-b>65536 or valid_utf8(s,b,e)!=0:
            return E_STATE
        if count(s,b,e,0)!=getr(s,128+(i//16)*8):
            return E_STATE
        i=i+16
    if getr(s,160)>getr(s,72) or getr(s,184)>getr(s,144) or getr(s,192)>getr(s,152) or getr(s,200)>getr(s,152):
        return E_STATE
    if getr(s,208)!=18446744073709551615 and getr(s,208)>=getr(s,72):
        return E_STATE
    if getr(s,224)>getr(s,104) or getr(s,232)>getr(s,104) or getr(s,240)>1 or getr(s,128)>1:
        return E_STATE
    if valid_utf8(s,getr(s,256),getr(s,256)+getr(s,224))!=0:
        return E_STATE
    return state_rows_valid(s)

def state_rows_valid(s:readbuf)->u64:
    i=0
    a=getr(s,32)
    b=getr(s,16)
    chars=0
    raw=0
    while i<getr(s,72):
        row=getr(s,64)+i*80
        ae=getr(s,row+8)
        be=getr(s,row+24)
        if getr(s,row)!=a or getr(s,row+16)!=b or ae<a or be<b or ae>getr(s,40) or be>getr(s,24):
            return E_STATE
        if valid_utf8(s,a,ae)!=0 or valid_utf8(s,b,be)!=0:
            return E_STATE
        n=count(s,a,ae,0)
        if getr(s,row+32)!=chars or getr(s,row+40)!=chars+n or getr(s,row+56)>n or getr(s,row+48)>1:
            return E_STATE
        tn=count(s,b,be,0)
        if getr(s,row+64)!=tn or getr(s,row+72)>tn:
            return E_STATE
        if i==getr(s,160):
            if getr(s,176)!=raw or getr(s,168)>tn:
                return E_STATE
        chars=chars+n
        raw=raw+tn
        a=ae
        b=be
        i=i+1
    if a!=getr(s,40) or b!=getr(s,24) or chars!=getr(s,144) or raw!=getr(s,136):
        return E_STATE
    if getr(s,160)==getr(s,72):
        if getr(s,176)!=raw or getr(s,168)!=0:
            return E_STATE
    return 0

def packet_valid(p:readbuf)->u64:
    if length(p)<136:
        return E_ARGUMENT
    if getr(p,0)!=INPUT_MAGIC or getr(p,8)>1 or getr(p,16)>1:
        return E_ARGUMENT
    if getr(p,24)>65536 or getr(p,32)>4096 or getr(p,40)>4096 or getr(p,48)>4096 or getr(p,56)>4000000 or getr(p,64)>4096:
        return E_PROFILE
    i=72
    while i<120:
        if i<104 or getr(p,16)!=0:
            b=getr(p,i)
            n=getr(p,i+8)
            if range_ok(p,b,n)==0:
                return E_ARGUMENT
            if valid_utf8(p,b,b+n)!=0:
                return E_UTF8
        i=i+16
    if getr(p,8)==0:
        if getr(p,128)!=0:
            return E_ARGUMENT
    else:
        n=getr(p,128)
        if n>4096:
            return E_PROFILE
        base=getr(p,120)
        if range_ok(p,base,n*48)==0:
            return E_ARGUMENT
        i=0
        referenced=0
        while i<n:
            row=base+i*48
            j=0
            while j<32:
                b=getr(p,row+j)
                length=getr(p,row+j+8)
                if range_ok(p,b,length)==0:
                    return E_ARGUMENT
                referenced=referenced+length
                if referenced>131072:
                    return E_PROFILE
                if valid_utf8(p,b,b+length)!=0:
                    return E_UTF8
                j=j+16
            i=i+1
    if getr(p,24)==0 or getr(p,32)==0 or getr(p,40)==0 or getr(p,48)==0 or getr(p,56)==0:
        return E_LIMITS
    if getr(p,80)>getr(p,24) or getr(p,96)>getr(p,24):
        return E_TEXT
    if getr(p,16)!=0:
        if getr(p,112)>getr(p,24):
            return E_TEXT
        if equal(p,getr(p,104),getr(p,104)+getr(p,112),2,p,getr(p,88),getr(p,88)+getr(p,96),2)==0:
            return E_UNALIGNED
    return 0

def append(w:mutbuf,n:u64,limit:u64,a:u64,ae:u64,b:u64,be:u64)->u64:
    if n>=limit:
        return E_SEGMENTS
    row=SEGS+n*32
    put(w,row,a)
    put(w,row+8,ae)
    put(w,row+16,b)
    put(w,row+24,be)
    return n+1

def explicit(p:readbuf,w:mutbuf)->u64:
    n=getr(p,128)
    if n>getr(p,40):
        return E_SEGMENTS
    a=getr(p,88)
    b=getr(p,72)
    chars=0
    i=0
    while i<n:
        row=getr(p,120)+i*48
        sa=getr(p,row)
        an=getr(p,row+8)
        sb=getr(p,row+16)
        bn=getr(p,row+24)
        if an>getr(p,88)+getr(p,96)-a or bn>getr(p,72)+getr(p,80)-b:
            return E_SEGMENT_SHAPE
        end=chars+count(p,sa,sa+an,0)
        if getr(p,row+32)!=chars or getr(p,row+40)!=end:
            return E_SEGMENT_SHAPE
        if compare(p,a,a+an,sa,sa+an)!=0 or compare(p,b,b+bn,sb,sb+bn)!=0:
            return E_SEGMENT_SHAPE
        append(w,i,getr(p,40),a,a+an,b,b+bn)
        a=a+an
        b=b+bn
        chars=end
        i=i+1
    if a!=getr(p,88)+getr(p,96) or b!=getr(p,72)+getr(p,80):
        return E_SEGMENT_SHAPE
    return n

def tokenize(p:readbuf,w:mutbuf,b:u64,e:u64,table:u64,limit:u64)->u64:
    i=b
    begin=b
    n=0
    whitespace=False
    while i<e:
        pair=decode(p,i)
        current=(klass(pair & 4294967295) & 8)!=0
        if current!=whitespace:
            if n>=limit:
                return E_TOKENS
            put(w,table+n*16,begin)
            put(w,table+n*16+8,i)
            n=n+1
            begin=i
            whitespace=current
        i=pair >> 32
    needed=choose(whitespace,2,1)
    if n+needed>limit:
        return E_TOKENS
    put(w,table+n*16,begin)
    put(w,table+n*16+8,e)
    n=n+1
    if whitespace:
        put(w,table+n*16,e)
        put(w,table+n*16+8,e)
        n=n+1
    return n

def sort_tokens(p:readbuf,w:mutbuf,n:u64)->u64:
    i=0
    while i<n:
        put(w,SORTA+i*8,i)
        i=i+1
    src=SORTA
    dst=SORTB
    width=1
    while width<n:
        start=0
        while start<n:
            a=start
            ae=minimum(start+width,n)
            b=ae
            be=minimum(start+width*2,n)
            k=start
            while k<be:
                left=1
                if a>=ae:
                    left=0
                else:
                    if b<be:
                        ar=TOKB+getm(w,src+a*8)*16
                        br=TOKB+getm(w,src+b*8)*16
                        if compare(p,getm(w,ar),getm(w,ar+8),getm(w,br),getm(w,br+8))==2:
                            left=0
                index=b
                if left!=0:
                    index=a
                    a=a+1
                else:
                    b=b+1
                put(w,dst+k*8,getm(w,src+index*8))
                k=k+1
            start=be
        temp=src
        src=dst
        dst=temp
        width=width*2
    return src

def bound(p:readbuf,w:mutbuf,a:u64,ae:u64,sorted:u64,n:u64,upper:u64)->u64:
    lo=0
    hi=n
    while lo<hi:
        mid=(lo+hi) >> 1
        row=TOKB+getm(w,sorted+mid*8)*16
        cmp=compare(p,getm(w,row),getm(w,row+8),a,ae)
        if cmp==1 or (cmp==0 and upper!=0):
            lo=mid+1
        else:
            hi=mid
    return lo

def longest(p:readbuf,w:mutbuf,alo:u64,ahi:u64,blo:u64,bhi:u64,sorted:u64,nb:u64)->u64:
    put(w,16,alo)
    put(w,24,blo)
    put(w,32,0)
    epoch=getm(w,8)+2
    i=alo
    while i<ahi:
        row=TOKA+i*16
        lo=bound(p,w,getm(w,row),getm(w,row+8),sorted,nb,0)
        hi=bound(p,w,getm(w,row),getm(w,row+8),sorted,nb,1)
        while hi>lo:
            hi=hi-1
            j=getm(w,sorted+hi*8)
            work=getm(w,0)+1
            put(w,0,work)
            if work>getr(p,56):
                return E_DIFF
            if j>=blo and j<bhi:
                k=1
                if j>0:
                    if getm(w,STAMP+(j-1)*8)==epoch-1:
                        k=getm(w,DP+(j-1)*8)+1
                put(w,DP+j*8,k)
                put(w,STAMP+j*8,epoch)
                ai=i+1-k
                bj=j+1-k
                size=getm(w,32)
                if k>size or (k==size and ai==getm(w,16) and bj<getm(w,24)):
                    put(w,16,ai)
                    put(w,24,bj)
                    put(w,32,k)
        epoch=epoch+1
        i=i+1
    put(w,8,epoch)
    return 0

def find_blocks(p:readbuf,w:mutbuf,na:u64,nb:u64,sorted:u64)->u64:
    put(w,0,0)
    put(w,8,0)
    fill_range(w,STAMP,32768,0)
    put(w,STACK,0)
    put(w,STACK+8,na)
    put(w,STACK+16,0)
    put(w,STACK+24,nb)
    stackn=1
    blocks=0
    while stackn>0:
        stackn=stackn-1
        row=STACK+stackn*32
        alo=getm(w,row)
        ahi=getm(w,row+8)
        blo=getm(w,row+16)
        bhi=getm(w,row+24)
        status=longest(p,w,alo,ahi,blo,bhi,sorted,nb)
        if status!=0:
            return status
        ai=getm(w,16)
        bj=getm(w,24)
        n=getm(w,32)
        if n>0:
            put(w,BLOCKS+blocks*24,ai)
            put(w,BLOCKS+blocks*24+8,bj)
            put(w,BLOCKS+blocks*24+16,n)
            blocks=blocks+1
            if alo<ai and blo<bj:
                put(w,STACK+stackn*32,alo)
                put(w,STACK+stackn*32+8,ai)
                put(w,STACK+stackn*32+16,blo)
                put(w,STACK+stackn*32+24,bj)
                stackn=stackn+1
            if ai+n<ahi and bj+n<bhi:
                put(w,STACK+stackn*32,ai+n)
                put(w,STACK+stackn*32+8,ahi)
                put(w,STACK+stackn*32+16,bj+n)
                put(w,STACK+stackn*32+24,bhi)
                stackn=stackn+1
    return blocks

def order_blocks(w:mutbuf,n:u64)->u64:
    i=1
    while i<n:
        a=getm(w,BLOCKS+i*24)
        b=getm(w,BLOCKS+i*24+8)
        size=getm(w,BLOCKS+i*24+16)
        j=i
        move=1
        while j>0 and move!=0:
            prev=BLOCKS+(j-1)*24
            if getm(w,prev)>a:
                put(w,prev+24,getm(w,prev))
                put(w,prev+32,getm(w,prev+8))
                put(w,prev+40,getm(w,prev+16))
                j=j-1
            else:
                move=0
        put(w,BLOCKS+j*24,a)
        put(w,BLOCKS+j*24+8,b)
        put(w,BLOCKS+j*24+16,size)
        i=i+1
    i=0
    out=0
    while i<n:
        row=BLOCKS+i*24
        a=getm(w,row)
        b=getm(w,row+8)
        size=getm(w,row+16)
        merge=0
        if out>0:
            prev=BLOCKS+(out-1)*24
            old=getm(w,prev+16)
            if getm(w,prev)+old==a and getm(w,prev+8)+old==b:
                put(w,prev+16,old+size)
                merge=1
        if merge==0:
            put(w,BLOCKS+out*24,a)
            put(w,BLOCKS+out*24+8,b)
            put(w,BLOCKS+out*24+16,size)
            out=out+1
        i=i+1
    return out

def findtag(p:readbuf,i:u64,e:u64)->u64:
    while i<e:
        if byte(p,i)==60:
            end=tag(p,i+1,e)
            if end>e:
                return (e << 32) | e
            if end>i+2:
                return (end << 32) | i
            i=end
        else:
            i=i+1
    return (e << 32) | e

def tokenend(p:readbuf,b:u64,e:u64)->u64:
    first=decode(p,b)
    ws=klass(first & 4294967295) & 8
    b=first >> 32
    while b<e:
        pair=decode(p,b)
        if (klass(pair & 4294967295) & 8)!=ws:
            return b
        b=pair >> 32
    return b

def split_equal(p:readbuf,w:mutbuf,ab:u64,ae:u64,bb:u64,n:u64,limit:u64)->u64:
    if ab==ae:
        return n
    tagspan=findtag(p,ab,ae)
    if (tagspan & 4294967295)==ae:
        return append(w,n,limit,ab,ae,bb,bb+ae-ab)
    i=ab
    run=ab
    previous=2
    while i<ae:
        end=tokenend(p,i,ae)
        while (tagspan >> 32)<=i and (tagspan & 4294967295)<ae:
            tagspan=findtag(p,tagspan >> 32,ae)
        tagged=choose((tagspan & 4294967295)<end and (tagspan >> 32)>i,1,0)
        if previous!=2 and previous!=tagged:
            n=append(w,n,limit,run,i,bb+run-ab,bb+i-ab)
            if n>=2147483648:
                return n
            run=i
        previous=tagged
        i=end
    return append(w,n,limit,run,ae,bb+run-ab,bb+ae-ab)

def tokenpos(p:readbuf,w:mutbuf,table:u64,i:u64,n:u64)->u64:
    if i<n:
        return getm(w,table+i*16)
    if table==TOKA:
        return getr(p,88)+getr(p,96)
    return getr(p,72)+getr(p,80)

def segments_blocks(p:readbuf,w:mutbuf,na:u64,nb:u64,blocks:u64)->u64:
    i=0
    j=0
    k=0
    segments=0
    while k<=blocks:
        ai=na
        bj=nb
        n=0
        if k<blocks:
            ai=getm(w,BLOCKS+k*24)
            bj=getm(w,BLOCKS+k*24+8)
            n=getm(w,BLOCKS+k*24+16)
        if i<ai or j<bj:
            segments=append(w,segments,getr(p,40),tokenpos(p,w,TOKA,i,na),tokenpos(p,w,TOKA,ai,na),tokenpos(p,w,TOKB,j,nb),tokenpos(p,w,TOKB,bj,nb))
            if segments>=2147483648:
                return segments
        if n>0:
            a=getm(w,TOKA+ai*16)
            ae=getm(w,TOKA+(ai+n-1)*16+8)
            b=getm(w,TOKB+bj*16)
            segments=split_equal(p,w,a,ae,b,segments,getr(p,40))
            if segments>=2147483648:
                return segments
        i=ai+n
        j=bj+n
        k=k+1
    return segments

def auto_segments(p:readbuf,w:mutbuf)->u64:
    na=tokenize(p,w,getr(p,88),getr(p,88)+getr(p,96),TOKA,getr(p,32))
    if na>=2147483648:
        return na
    nb=tokenize(p,w,getr(p,72),getr(p,72)+getr(p,80),TOKB,getr(p,32))
    if nb>=2147483648:
        return nb
    sorted=sort_tokens(p,w,nb)
    blocks=find_blocks(p,w,na,nb,sorted)
    if blocks>=2147483648:
        return blocks
    blocks=order_blocks(w,blocks)
    return segments_blocks(p,w,na,nb,blocks)

def create(p:readbuf,s:mutbuf,w:mutbuf)->u64:
    status=packet_valid(p)
    if status!=0:
        return status
    if length(w)<WORK_BYTES:
        return E_SMALL
    n=0
    if getr(p,8)==0:
        n=auto_segments(p,w)
    else:
        n=explicit(p,w)
    if n>=2147483648:
        return n
    ob=getr(p,88)
    oe=ob+getr(p,96)
    tb=getr(p,72)
    te=tb+getr(p,80)
    lb=ob
    le=oe
    if getr(p,16)!=0:
        lb=getr(p,104)
        le=lb+getr(p,112)
    so=288+te-tb
    sl=so+oe-ob
    se=sl+le-lb
    table=(se+7) & 18446744073709551608
    overflow=table+n*80
    needed=overflow+getr(p,48)
    if needed>length(s):
        return E_SMALL
    fill_range(s,0,288,0)
    put(s,0,STATE_MAGIC)
    put(s,8,needed)
    put(s,16,288)
    put(s,24,so)
    put(s,32,so)
    put(s,40,sl)
    put(s,48,sl)
    put(s,56,se)
    put(s,64,table)
    put(s,72,n)
    i=0
    while i<6:
        put(s,80+i*8,getr(p,24+i*8))
        i=i+1
    put(s,128,equal(p,lb,le,4,p,ob,oe,4))
    put(s,136,count(p,tb,te,0))
    put(s,144,count(p,ob,oe,0))
    put(s,152,count(p,lb,le,0))
    put(s,208,18446744073709551615)
    put(s,256,overflow)
    copy_range(s,p,288,tb,te-tb)
    copy_range(s,p,so,ob,oe-ob)
    copy_range(s,p,sl,lb,le-lb)
    fill_range(s,se,table-se,0)
    fill_range(s,overflow,getr(p,48),0)
    i=0
    chars=0
    while i<n:
        wr=SEGS+i*32
        row=table+i*80
        a=getm(w,wr)
        ae=getm(w,wr+8)
        b=getm(w,wr+16)
        be=getm(w,wr+24)
        original_chars=count(p,a,ae,0)
        put(s,row,so+a-ob)
        put(s,row+8,so+ae-ob)
        put(s,row+16,288+b-tb)
        put(s,row+24,288+be-tb)
        put(s,row+32,chars)
        chars=chars+original_chars
        put(s,row+40,chars)
        put(s,row+48,transformed(p,a,ae,b,be))
        put(s,row+56,count(p,a,ae,2))
        put(s,row+64,count(p,b,be,0))
        put(s,row+72,count(p,b,be,2))
        i=i+1
    return 0

def prepare_update(s:readbuf,q:readbuf,w:mutbuf)->u64:
    status=state_valid(s)
    if status!=0:
        return status
    if valid_utf8(q,0,length(q))!=0:
        return E_UTF8
    if length(q)>getr(s,104):
        return E_WORD
    if length(w)<288+getr(s,104):
        return E_SMALL
    return advance_impl(s,q,w)

def public_belongs(s:readbuf,q:readbuf)->u64:
    status=state_valid(s)
    if status!=0:
        return status
    if valid_utf8(q,0,length(q))!=0:
        return E_UTF8
    if length(q)>getr(s,104):
        return E_WORD
    return belongs(s,q,0,length(q))

def public_snapshot(s:readbuf,o:mutbuf)->u64:
    status=state_valid(s)
    if status!=0:
        return status
    n=snapshot_size(s)
    if n>length(o):
        return E_SMALL
    return snapshot(s,o)

def reset_impl(s:mutbuf)->u64:
    fill_range(s,160,88,0)
    put(s,208,18446744073709551615)
    fill_range(s,getm(s,256),getm(s,104),0)
    return 0

def default_packet(o:mutbuf)->u64:
    if length(o)<136:
        return E_SMALL
    fill_range(o,0,136,0)
    put(o,0,INPUT_MAGIC)
    put(o,24,65536)
    put(o,32,4096)
    put(o,40,4096)
    put(o,48,4096)
    put(o,56,4000000)
    put(o,64,3)
    put(o,72,136)
    put(o,88,136)
    put(o,104,136)
    return 136
