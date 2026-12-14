"""Actual original AudioHook controls and independent borrowed-field observations."""
from __future__ import annotations
import argparse, base64, ctypes as C, hashlib, json, random, tomllib, zlib
from pathlib import Path
from native import Buffer

ROOT=Path(__file__).resolve().parents[2]
GOLDEN=Path(__file__).with_name("fixtures")/"audiohook_control_original.json"
E=0x80000000
NAMES=("version","type","seq","clientseq","id","position","parameters")
SOURCES={"genesys":ROOT/"rust/crates/pipecat-protocol/src/genesys.rs",
         "protocol":ROOT/"rust/crates/pipecat-protocol/src/lib.rs","lock":ROOT/"rust/Cargo.lock",
         "bridge":Path(__file__).with_name("audiohook_control_oracle.rs"),
         "builder":Path(__file__).with_name("build_audiohook_control_oracle.py")}
BASE=b'{"version":"2","type":"ping","seq":1,"id":"session"}'

def digest(raw):return hashlib.sha256(raw).hexdigest()
def encoded(obj):return json.dumps(obj,ensure_ascii=True,separators=(",",":")).encode()

def cases():
    def emit(s,limit=1048576):return (s,limit)
    yield emit(BASE)
    full={"version":"2","type":"ping","seq":9,"clientseq":8,"id":"session",
          "position":"PT1.25S","parameters":{"nested":[1,True,None,{"x":"y"}]}}
    yield emit(encoded(full))
    values=[None,True,False,0,1,-1,-0.0,1.0,[],{},[1],"","x","2","PT1.5S",2**64-1,2**64]
    for name in NAMES:
        for value in values:
            obj=dict(full);obj[name]=value;yield emit(encoded(obj))
        obj=dict(full);obj.pop(name);yield emit(encoded(obj))
        for first,last in ((encoded(full[name]),encoded(full[name])),(b"null",encoded(full[name]))):
            rest={k:v for k,v in full.items() if k!=name}
            text=encoded(rest)[:-1]+b","+encoded(name)+b":"+first+b","+encoded(name)+b":"+last+b"}"
            yield emit(text)
        esc='"\\u%04x%s"'%(ord(name[0]),name[1:])
        yield emit(encoded(full).replace(encoded(name),esc.encode(),1))
    array=[full[k] for k in NAMES]
    for n in range(9):yield emit(encoded((array+[0])[:n]))
    for field in range(7):
        for value in values:
            copy=list(array);copy[field]=value;yield emit(encoded(copy))
    for seq in (b"0",b"1",b"18446744073709551615",b"18446744073709551616",
                b"-1",b"-0",b"1.0",b"1e0",b"1e9999",b"9999999999999999999999999999"):
        yield emit(BASE.replace(b'"seq":1',b'"seq":'+seq))
        yield emit(BASE[:-1]+b',"clientseq":'+seq+b"}")
    for text in ("PT0S","PT-0S","PT-1e-9999S","PT-1S","PT+1.S","PT.1S","PT1e309S",
                 "PT1.7976931348623157e308S","PT5e-324S","PT-5e-324S","PTS","PT1s",
                 "pt1S"," PT1S","PTNaNS","PTinfS","PT1.25S","PT01S","PT1_0S"):
        yield emit(BASE[:-1]+b',"position":'+encoded(text)+b"}")
    for name in ("type","id"):
        for value in ("","\u0000"," \n","é","😀","\ud800","\udc00"):
            yield emit(encoded({**json.loads(BASE),name:value}))
    ignored=(b"1e99999999",b"-1e-99999999",b'"\\ud800"',b'"\\udc00"',
             b'{"\\ud800":"\\udc00"}',b"[1e99999,2]",b'{"x":null,"x":2}',
             b'"\\q"',b"[1,]",b'{"x":1,}',b"[}",b"tru",b"+1",b"01",b"1.")
    for raw in ignored:
        yield emit(BASE[:-1]+b',"unknown":'+raw+b"}")
        yield emit(BASE[:-1]+b',"parameters":{"x":'+raw+b"}}")
    for depth in (0,1,2,124,125,126,127,128,256,4096):
        nested=b"["*depth+b"0"+b"]"*depth
        yield emit(BASE[:-1]+b',"unknown":'+nested+b"}")
        yield emit(BASE[:-1]+b',"parameters":{"x":'+nested+b"}}")
    yield emit(BASE[:-1]+b',"unknown":null,"unknown":1e9999}')
    yield emit(BASE[:-1]+b',"parameters":{"x":1,"x":2,"\\u0078":3}}')
    yield emit(BASE[:-1]+b',"parameters":{"x":1e9999,"x":2}}')
    yield emit(b'{"version":"1","type":"","seq":0,"id":"","position":"bad"}')
    yield emit(b'{"version":"1","type":"","seq":0,"id":"","position":"bad","parameters":null}')
    good=encoded(full)
    for n in range(len(good)):yield emit(good[:n])
    for suffix in (b" ",b"\n",b"null",b" {}",b",",b"\x00"):yield emit(BASE+suffix)
    for byte in range(256):
        for key in (b"unknown",b"id"):
            prefix=BASE[:-1] if key==b"unknown" else b'{"version":"2","type":"ping","seq":1'
            yield emit(prefix+b',"'+key+b'":"'+bytes([byte])+b'"}')
    for cp in range(0xd800,0xe000):
        raw=('"\\u%04x"'%cp).encode()
        yield emit(BASE[:-1]+b',"unknown":'+raw+b"}")
        yield emit(BASE[:-1]+b',"parameters":{"x":'+raw+b"}}")
    for limit in (0,len(BASE)-1,len(BASE),len(BASE)+1,2**64-1):yield emit(BASE,limit)
    rng=random.Random(801355)
    for _ in range(1800):
        b=bytearray(good);count=rng.randrange(1,4)
        for _ in range(count):
            mode=rng.randrange(3);at=rng.randrange(len(b)+1)
            if mode==0 and at<len(b):b[at]=rng.randrange(256)
            elif mode==1:b[at:at]=bytes([rng.randrange(256)])
            elif at<len(b):del b[at]
        yield emit(bytes(b))

def ws(s,i):
    while i<len(s) and s[i] in b" \t\r\n":i+=1
    return i

def string_end(s,i):
    i+=1
    while i<len(s):
        if s[i]==34:return i+1
        if s[i]==92:i+=1
        i+=1
    raise ValueError("unterminated reference string")

def value_end(s,i):
    if s[i]==34:return string_end(s,i),0
    if s[i] not in (91,123):
        j=i
        while j<len(s) and s[j] not in b" \t\r\n,]}":j+=1
        return j,0
    level=0;maximum=0
    while i<len(s):
        ch=s[i]
        if ch==34:i=string_end(s,i);continue
        if ch in (91,123):level+=1;maximum=max(maximum,level)
        elif ch in (93,125):
            level-=1
            if level==0:return i+1,maximum
        i+=1
    raise ValueError("unterminated reference container")

def observed_metadata(source,original):
    """Locate already-original-admitted tokens without using native parse logic."""
    i=ws(source,0);root=1 if source[i]==123 else 2;i=ws(source,i+1)
    fields={};depth=0;ordinal=0
    while source[i] not in (93,125):
        if root==1:
            end=string_end(source,i);name=json.loads(source[i:end])
            i=ws(source,end);assert source[i]==58;i=ws(source,i+1)
        else:name=NAMES[ordinal]
        start=i;end,nesting=value_end(source,i)
        if name in NAMES:fields[name]=(start,end)
        else:depth=max(depth,nesting)
        ordinal+=1;i=ws(source,end)
        if source[i] in (93,125):break
        assert source[i]==44;i=ws(source,i+1)
    message=original["message"]
    mask=sum(1<<NAMES.index(name) for name in fields)
    flags=(1 if message.get("clientseq") is not None else 0)|(2 if message.get("position") is not None else 0)
    words=[1,root,mask,flags,message["seq"],message.get("clientseq") or 0,original["position_bits"] or 0,depth]
    for name in NAMES:
        if name not in fields or name in ("position","clientseq") and message.get(name) is None:
            words.extend((0,0));continue
        start,end=fields[name];aux=0
        if name in ("version","type","id","position"):aux=len(message[name].encode())
        elif name in ("seq","clientseq"):aux=message[name]
        words.extend(((end<<32)|start,aux))
    return words+[0,0]

def verify_receipt(receipt):
    from build_audiohook_control_oracle import function
    assert receipt["schema"]=="pipecat.audiohook-control.original.v1"
    assert receipt["inputs"]=={n:digest(p.read_bytes()) for n,p in SOURCES.items()}
    assert receipt["rustc"].startswith("rustc 1.98.0 ")
    assert "release: 1.98.0\n" in receipt["rustc_verbose"]
    assert len(receipt["rustc_sha256"])==64
    locked={(p["name"],p["version"]):(p.get("source"),p.get("checksum"))
            for p in tomllib.loads(SOURCES["lock"].read_text())["package"]}
    dependencies=receipt["dependencies"]
    for p in dependencies:
        assert locked.get((p["name"],p["version"]))==(p.get("source"),p.get("checksum"))
    assert {("serde","1.0.229"),("serde_json","1.0.151")}<={(p["name"],p["version"]) for p in dependencies}
    source=SOURCES["genesys"].read_text();start=source.index("#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]")
    selected='pub const PROTOCOL_VERSION: &str = "2";\n'+source[start:source.index("/// The caller supplies",start)]
    selected+=function(source,"pub fn parse_position(")
    selected+=function(SOURCES["protocol"].read_text(),"pub(crate) fn check_size(")
    assert digest(selected.encode())==receipt["selected_sha256"]

class Original:
    def __init__(self,path):
        path=Path(path).resolve();receipt_path=path.parents[2]/"oracle-build.json"
        self.receipt=json.loads(receipt_path.read_text())
        verify_receipt(self.receipt)
        assert self.receipt["schema"]=="pipecat.audiohook-control.original.v1"
        assert self.receipt["inputs"]=={n:digest(p.read_bytes()) for n,p in SOURCES.items()}
        assert self.receipt["library_sha256"]==digest(path.read_bytes())
        assert self.receipt["rustc"].startswith("rustc 1.98.0 ")
        self.library=C.CDLL(str(path))
        self.fn=self.library.audiohook_control_original
        self.fn.argtypes=[C.c_void_p,C.c_size_t,C.c_size_t,C.c_void_p,C.c_size_t];self.fn.restype=C.c_uint64
        self.calls=0
    def parse(self,source,limit=1048576):
        inp,out=Buffer(source),Buffer(max(4096,2*len(source)+4096),fill=0xcc)
        result=self.fn(inp.ptr,inp.size,limit,out.ptr,out.size);self.calls+=1
        inp.assert_canaries();out.assert_canaries();assert inp.bytes()==source
        if result>=E:
            assert out.bytes()==b"\xcc"*out.size
            return result,None
        assert out.bytes()[result:]==b"\xcc"*(out.size-result)
        return 0,json.loads(out.bytes()[:result])

def write_golden(path):
    original=Original(path);rows=[]
    for source,limit in cases():
        result,value=original.parse(source,limit)
        metadata=observed_metadata(source,value) if result==0 else None
        rows.append([digest(source),limit,result,metadata])
    raw=json.dumps(rows,separators=(",",":")).encode()
    record={"schema":"pipecat.audiohook-control.controls.v1",
            "inputs":{n:digest(p.read_bytes()) for n,p in SOURCES.items()},
            "generator_sha256":digest(Path(__file__).read_bytes()),"oracle":original.receipt,
            "cases":len(rows),"actual_rust_calls":original.calls,"raw_sha256":digest(raw),
            "zlib_base64":base64.b64encode(zlib.compress(raw,9)).decode()}
    GOLDEN.parent.mkdir(exist_ok=True);GOLDEN.write_text(json.dumps(record,indent=2)+"\n")
    return {"cases":len(rows),"actual_rust_calls":original.calls,"raw_sha256":record["raw_sha256"]}

def golden():
    record=json.loads(GOLDEN.read_text())
    assert record["schema"]=="pipecat.audiohook-control.controls.v1"
    assert record["generator_sha256"]==digest(Path(__file__).read_bytes())
    assert record["inputs"]=={n:digest(p.read_bytes()) for n,p in SOURCES.items()}
    assert record["oracle"]["inputs"]==record["inputs"]
    verify_receipt(record["oracle"])
    raw=zlib.decompress(base64.b64decode(record["zlib_base64"],validate=True))
    assert digest(raw)==record["raw_sha256"]
    rows=json.loads(raw);assert len(rows)==record["cases"]==record["actual_rust_calls"]
    return rows,record

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--oracle",required=True);a=p.parse_args()
    print(json.dumps(write_golden(a.oracle),sort_keys=True))
