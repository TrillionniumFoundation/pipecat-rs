"""Native POST signing construction, full-original Rust differential, and ABI tests."""
from __future__ import annotations
import ctypes as C
import hashlib
import hmac
import json
import os
from pathlib import Path
import random
import shutil
import struct
import subprocess
import sys
import tempfile
import tomllib
import unittest

from native import Buffer, load_module

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
INVALID,SMALL,LARGE,ALLOCATION=0x80000001,0x80000002,0x80000003,0x80000004
MAX=1<<20
SCRATCH=4324
REPORT=80
FIELDS=("access","secret","token","region","service","time","host","uri")
SPANS=("canonical","scope","text","signature","authorization","headers","names","bodyhash")
BASE=dict(access="AKIDEXAMPLE",secret="wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
          token="TOKEN/+=",region="us-east-1",service="polly",time="20241010T010203Z",
          host="polly.us-east-1.amazonaws.com",uri="/v1/speech",
          body_hex=b'{"Text":"hello","OutputFormat":"pcm"}'.hex())

def fixture():
    return json.loads((HERE/"data/aws_sigv4_original.json").read_text())
def data(case):
    if "body_pattern" in case:
        p=bytes.fromhex(case["body_pattern"]);n=case["body_length"]
        return (p*((n+len(p)-1)//len(p)))[:n]
    return bytes.fromhex(case.get("body_hex",""))
def field_bytes(case):
    c=dict(BASE);c.update(case)
    if "original" in case and case["original"]["ok"]:c["host"]=bytes.fromhex(case["original"]["host_hex"])
    values=[c.get(k) or b"" for k in FIELDS]
    return [v.encode() if isinstance(v,str) else v for v in values]
def packed(case):
    c=dict(BASE);c.update(case)
    header=bytearray(struct.pack("<II",int(c["token"] is not None),0));arena=bytearray()
    for value in field_bytes(c):
        header.extend(struct.pack("<II",len(arena),len(value)));arena.extend(value)
    return bytes(header),bytes(arena)
def args(buffers):
    result=[]
    for b in buffers:result.extend((b.ptr,b.size))
    return result
def reference(case,body=None):
    c=dict(BASE);c.update(case)
    access,secret,token,region,service,time,host,uri=field_bytes(c)
    if body is None:body=data(c)
    bodyhash=hashlib.sha256(body).hexdigest().encode()
    values={b"content-type":b"application/json",b"host":host,b"x-amz-content-sha256":bodyhash,b"x-amz-date":time}
    if c["token"] is not None:values[b"x-amz-security-token"]=token
    names=b";".join(sorted(values))
    unsigned=b"".join(k+b":"+values[k]+b"\n" for k in sorted(values))
    canonical=b"POST\n"+uri+b"\n\n"+unsigned+b"\n"+names+b"\n"+bodyhash
    scope=b"/".join((time[:8],region,service,b"aws4_request"))
    text=b"AWS4-HMAC-SHA256\n"+time+b"\n"+scope+b"\n"+hashlib.sha256(canonical).hexdigest().encode()
    key=b"AWS4"+secret
    for part in (time[:8],region,service,b"aws4_request",text):
        key=hmac.new(key,part,hashlib.sha256).digest()
    signature=key.hex().encode()
    authorization=b"AWS4-HMAC-SHA256 Credential="+access+b"/"+scope+b", SignedHeaders="+names+b", Signature="+signature
    values[b"authorization"]=authorization
    headers=b"".join(k+b":"+values[k]+b"\n" for k in sorted(values))
    result=dict(canonical=canonical,scope=scope,text=text,signature=signature,
                authorization=authorization,headers=headers,names=names,bodyhash=bodyhash,values=values)
    result["arena"]=b"".join(result[k] for k in ("bodyhash","canonical","scope","text","signature","authorization","headers"))
    return result
def make_buffers(case,output=None,scratch=SCRATCH,report=REPORT,body=None):
    d,s=packed(case);ref=reference(case,body=body)
    return [Buffer(d),Buffer(s),Buffer(data(case) if body is None else body),
            Buffer(len(ref["arena"]) if output is None else output,fill=0xA5),
            Buffer(scratch,fill=0x5A),Buffer(report,fill=0xC3)]

class SigV4NativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("protocol/aws_sigv4")
        cls.original=fixture()
    def unchanged(self,buffers,before):
        for b,old in zip(buffers,before):
            self.assertEqual(b.bytes(),old);b.assert_canaries()
    def success(self,case,body=None):
        ref=reference(case,body=body)
        buffers=make_buffers(case,output=len(ref["arena"])+7,scratch=SCRATCH+9,report=REPORT+11,body=body)
        initial=[b.bytes() for b in buffers]
        self.assertEqual(self.lib.pc_aws_sigv4_post_size(*args(buffers[:2])),len(ref["arena"]))
        self.assertEqual(self.lib.pc_aws_sigv4_post(*args(buffers)),0)
        self.unchanged(buffers[:3],initial[:3])
        out,scratch,report=buffers[3:]
        self.assertEqual(out.bytes(),ref["arena"]+bytes([0xA5])*7)
        self.assertEqual(scratch.bytes(),bytes(SCRATCH)+bytes([0x5A])*9)
        self.assertEqual(report.bytes()[80:],bytes([0xC3])*11)
        words=struct.unpack("<20I",report.bytes()[:80])
        self.assertEqual(words[:4],(len(ref["arena"]),len(ref["values"]),3 if case.get("token",BASE["token"]) is not None else 1,0))
        for i,name in enumerate(SPANS):
            off,n=words[4+2*i:6+2*i]
            self.assertLessEqual(off+n,words[0]);self.assertEqual(n,len(ref[name]))
            self.assertEqual(out.bytes()[off:off+n],ref[name])
        for b in buffers:b.assert_canaries()
        return ref
    def test_01_original_sources_and_dependencies_are_bound(self):
        r=self.original["receipt"]
        self.assertEqual(r["original_auth_sha256"],hashlib.sha256((ROOT/"rust/crates/pipecat-aws-common/src/auth.rs").read_bytes()).hexdigest())
        self.assertEqual(r["original_lock_sha256"],hashlib.sha256((ROOT/"rust/Cargo.lock").read_bytes()).hexdigest())
        self.assertEqual(r["bridge_sha256"],hashlib.sha256((HERE/"aws_sigv4_oracle.rs").read_bytes()).hexdigest())
        self.assertTrue(r["test_only"]);self.assertEqual(r["cases"],len(self.original["cases"]))
        lock={(p["name"],p["version"]):p for p in tomllib.loads((ROOT/"rust/Cargo.lock").read_text())["package"]}
        for p in r["dependencies"]:
            original=lock[(p["name"],p["version"])]
            for key in ("source","checksum"):self.assertEqual(p.get(key),original.get(key))
        from build_aws_sigv4_oracle import input_line
        transcript="\n".join(input_line(c) for c in self.original["cases"])+"\n"
        self.assertEqual(r["input_sha256"],hashlib.sha256(transcript.encode()).hexdigest())
        lines=[]
        for c in self.original["cases"]:
            old=c["original"]
            if old["ok"]:
                lines.append("\t".join(["OK",old["host_hex"]]+[
                    h["name"]+":"+h["value_hex"]+":"+str(int(h["sensitive"])) for h in old["headers"]]))
            else:lines.append("ERR\t"+old["stage"])
        self.assertEqual(r["output_sha256"],hashlib.sha256(("\n".join(lines)+"\n").encode()).hexdigest())
        pins={(p["name"],p["version"]) for p in r["dependencies"]}
        for p in [("chrono","0.4.45"),("hmac","0.12.1"),("sha2","0.10.9"),("url","2.5.8"),("reqwest","0.12.28")]:self.assertIn(p,pins)
    def test_02_original_rust_all_headers_and_errors(self):
        count=0
        for case in self.original["cases"]:
            with self.subTest(case=case["label"]):
                old=case["original"]
                if old["ok"]:
                    ref=self.success(case)
                    expected={h["name"].encode():bytes.fromhex(h["value_hex"]) for h in old["headers"]}
                    self.assertEqual(ref["values"],expected)
                    for h in old["headers"]:self.assertEqual(h["sensitive"],h["name"] in ("authorization","x-amz-security-token"))
                else:
                    # Invalid original cases retain the default already-parsed host.
                    b=make_buffers(case,output=2048);before=[x.bytes() for x in b]
                    self.assertEqual(self.lib.pc_aws_sigv4_post_size(*args(b[:2])),INVALID)
                    self.assertEqual(self.lib.pc_aws_sigv4_post(*args(b)),INVALID)
                    self.unchanged(b,before)
                count+=1
        self.assertEqual(count,381)
    def test_03_fixed_original_polly_signature(self):
        r=self.success(BASE)
        self.assertEqual(r["signature"],b"a5b8fbe19200b38348ce654d270277b2996cfeedccba4648c91bc9d51970b3c4")
    def test_04_body_and_key_padding_boundaries(self):
        rng=random.Random(0x504F5354)
        for n in range(0,260):
            c=dict(BASE,secret=("Ab+/="*100)[:1+n%129],token=None if n%2 else "T/+=")
            with self.subTest(length=n):
                self.success(c,bytes(rng.randrange(256) for _ in range(n)))
    def test_05_full_one_mib_body_and_max_credentials(self):
        self.success(dict(BASE,access="A"*256,secret="S"*4096,token="T"*16384),bytes(range(256))*4096)
    def test_06_capacity_rejection_is_atomic(self):
        c=dict(BASE);needed=len(reference(c)["arena"])
        for output,scratch,report in [(0,SCRATCH,REPORT),(needed-1,SCRATCH,REPORT),
            (needed,0,REPORT),(needed,SCRATCH-1,REPORT),(needed,SCRATCH,0),(needed,SCRATCH,REPORT-1)]:
            with self.subTest(capacities=(output,scratch,report)):
                b=make_buffers(c,output=output,scratch=scratch,report=report);before=[x.bytes() for x in b]
                self.assertEqual(self.lib.pc_aws_sigv4_post(*args(b)),SMALL);self.unchanged(b,before)
    def test_07_descriptor_and_utf8_rejections_are_atomic(self):
        good,strings=packed(BASE);variants=[]
        for n in [0,1,7,8,16,71,73]:variants.append(good[:n] if n<72 else good+b"\0")
        for pos,value in [(0,2),(4,1),(8,0xffffffff),(12,257),(16,len(strings)+1),(20,0xffffffff),(64,0xffffffff)]:
            d=bytearray(good);struct.pack_into("<I",d,pos,value);variants.append(bytes(d))
        d=bytearray(good);struct.pack_into("<I",d,0,0);variants.append(bytes(d))
        for d in variants:
            b=make_buffers(BASE);b[0]=Buffer(d);before=[x.bytes() for x in b]
            self.assertEqual(self.lib.pc_aws_sigv4_post_size(*args(b[:2])),INVALID)
            self.assertEqual(self.lib.pc_aws_sigv4_post(*args(b)),INVALID);self.unchanged(b,before)
        for key,value in [("uri",b"/\xff"),("uri",b"/\xed\xa0\x80"),("host",b"\xff"),("host",b"a\r\nb"),("host",b"a\0b"),("host",b"a\x7fb")]:
            c=dict(BASE,**{key:value});b=make_buffers(c);before=[x.bytes() for x in b]
            self.assertEqual(self.lib.pc_aws_sigv4_post(*args(b)),INVALID);self.unchanged(b,before)
    def test_08_exact_output_bound_and_one_over(self):
        base=dict(BASE,uri="/");base_total=len(reference(base)["arena"])
        c=dict(base,uri="/"+"u"*(MAX-base_total))
        b=make_buffers(c);self.assertEqual(b[3].size,MAX)
        self.assertEqual(self.lib.pc_aws_sigv4_post_size(*args(b[:2])),MAX)
        self.assertEqual(self.lib.pc_aws_sigv4_post(*args(b)),0)
        self.assertEqual(b[3].bytes(),reference(c)["arena"])
        for x in b:x.assert_canaries()
        c["uri"]+="u";b=make_buffers(c,output=MAX);before=[x.bytes() for x in b]
        self.assertEqual(self.lib.pc_aws_sigv4_post_size(*args(b[:2])),LARGE)
        self.assertEqual(self.lib.pc_aws_sigv4_post(*args(b)),LARGE);self.unchanged(b,before)
    def test_09_foreign_abi_guards(self):
        b=make_buffers(BASE);normal=args(b);before=[x.bytes() for x in b]
        for i in range(6):
            a=normal.copy();a[2*i+1]=MAX+1
            self.assertEqual(self.lib.pc_aws_sigv4_post(*a),1<<32)
            a=normal.copy();a[2*i]=None;a[2*i+1]=1
            self.assertEqual(self.lib.pc_aws_sigv4_post(*a),2<<32)
            a=normal.copy();a[2*i]=(1<<64)-2;a[2*i+1]=4
            self.assertEqual(self.lib.pc_aws_sigv4_post(*a),3<<32)
        for dst in (3,4,5):
            for src in range(6):
                if dst==src:continue
                a=normal.copy();a[2*dst]=b[src].ptr;a[2*dst+1]=1
                self.assertEqual(self.lib.pc_aws_sigv4_post(*a),4<<32)
        self.unchanged(b,before)
    def test_10_read_only_aliases_and_shared_descriptors(self):
        desc,strings=packed(BASE)
        b=make_buffers(BASE,body=strings);a=args(b);a[4:6]=[b[1].ptr,b[1].size]
        self.assertEqual(self.lib.pc_aws_sigv4_post(*a),0)
        self.assertEqual(b[3].bytes(),reference(BASE,body=strings)["arena"])
        d=bytearray(desc)
        for i in range(8):
            off,n=struct.unpack_from("<II",d,8+8*i);struct.pack_into("<II",d,8+8*i,off+72,n)
        combined=Buffer(d+strings);b=make_buffers(BASE)
        a=args(b);a[:4]=[combined.ptr,72,combined.ptr,combined.size]
        self.assertEqual(self.lib.pc_aws_sigv4_post_size(*a[:4]),b[3].size)
        self.assertEqual(self.lib.pc_aws_sigv4_post(*a),0)
        self.assertEqual(b[3].bytes(),reference(BASE)["arena"]);combined.assert_canaries()
    def test_11_repeated_calls_clear_scratch_and_preserve_tail(self):
        b=make_buffers(BASE,output=len(reference(BASE)["arena"])+19,scratch=SCRATCH+17,report=REPORT+13)
        for _ in range(20):
            self.assertEqual(self.lib.pc_aws_sigv4_post(*args(b)),0)
            self.assertEqual(b[4].bytes(),bytes(SCRATCH)+b"\x5a"*17)
            self.assertEqual(b[3].bytes()[-19:],b"\xa5"*19)
            self.assertEqual(b[5].bytes()[-13:],b"\xc3"*13)
        for x in b:x.assert_canaries()
    def test_12_allocation_failures_release_every_owner_and_wipe_copies(self):
        cc=shutil.which("cc") or shutil.which("gcc")
        self.assertIsNotNone(cc,"a C compiler is required only for the allocator fault-injection test harness")
        with tempfile.TemporaryDirectory(prefix="sigv4-allocation-test-") as td:
            root=Path(td);source=root/"allocator.c";library=root/"allocator.so";source.write_text(ALLOCATOR_C)
            subprocess.run([cc,"-shared","-fPIC","-O2","-Wall","-Wextra","-Werror",str(source),"-o",str(library)],check=True,capture_output=True,text=True)
            env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
            result=subprocess.run([sys.executable,"-B",str(Path(__file__).resolve()),"--allocation-probe"],
                                  env=env,capture_output=True,text=True,timeout=60)
            self.assertEqual(result.returncode,0,result.stderr or result.stdout)
            evidence=json.loads(result.stdout);self.assertEqual(evidence["status"],"PASS")
            self.assertEqual(evidence["fault_cases"],16);self.assertEqual(evidence["dirty_frees"],0)
    def test_13_direct_machine_receipt_and_deterministic_source(self):
        self.assertEqual(self.lib.pc_aws_sigv4_scratch_bytes(),SCRATCH)
        self.assertEqual(self.lib.pc_aws_sigv4_report_bytes(),REPORT)
        claims=self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for k in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):self.assertFalse(claims[k])
        subprocess.run([sys.executable,"-B",str(HERE.parent/"protocol/generate_aws_sigv4.py"),"--check"],check=True,capture_output=True,text=True)

# Test-only libc allocator interception. It performs no signing, crypto, parsing,
# or production dispatch. The C wrapper arms faults only around one HIA call,
# excluding Python's own allocations; every tracked free checks all owner bytes.
ALLOCATOR_C=r"""
#include <stddef.h>
#include <stdint.h>
extern void *__libc_malloc(size_t);
extern void *__libc_calloc(size_t,size_t);
extern void __libc_free(void *);
static __thread int armed;
static __thread uint64_t fail_at, requests, allocated, freed, dirty, live, peak;
static __thread void *ptrs[32];
static __thread size_t sizes[32];
static void track(void *p,size_t n) {
    if (!p) return;
    for (int i=0;i<32;i++) if (!ptrs[i]) {
        ptrs[i]=p;sizes[i]=n;allocated++;live++;if(live>peak)peak=live;return;
    }
    __builtin_trap();
}
void *malloc(size_t n) {
    if (!armed) return __libc_malloc(n);
    requests++;if(fail_at && requests==fail_at)return NULL;
    void *p=__libc_malloc(n);track(p,n);return p;
}
void *calloc(size_t n,size_t s) {
    if (!armed) return __libc_calloc(n,s);
    requests++;if(fail_at && requests==fail_at)return NULL;
    void *p=__libc_calloc(n,s);track(p,n*s);return p;
}
void free(void *p) {
    if(armed && p) for(int i=0;i<32;i++) if(ptrs[i]==p) {
        const volatile unsigned char *v=(const volatile unsigned char *)p;
        for(size_t j=0;j<sizes[i];j++) if(v[j]) {dirty++;break;}
        ptrs[i]=NULL;sizes[i]=0;freed++;live--;break;
    }
    __libc_free(p);
}
typedef uint64_t (*F4)(void*,uint64_t,void*,uint64_t);
typedef uint64_t (*F12)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t sigv4_fault_call(void *fn,const uint64_t *a,uint64_t kind,uint64_t fail,uint64_t *stats) {
    for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
    fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
    uint64_t result;
    if(kind==0)result=((F4)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3]);
    else result=((F12)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],
        (void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],
        (void*)(uintptr_t)a[8],a[9],(void*)(uintptr_t)a[10],a[11]);
    armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;
    return result;
}
"""
def allocation_probe():
    lib=load_module("protocol/aws_sigv4");shim=C.CDLL(None).sigv4_fault_call
    shim.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];shim.restype=C.c_uint64
    def invoke(case,kind,fail,output=None):
        b=make_buffers(case,output=output);before=[x.bytes() for x in b]
        values=[]
        for x in b[:2] if kind==0 else b:values.extend((x.ptr.value,x.size))
        vector=(C.c_uint64*len(values))(*values);stats=(C.c_uint64*6)()
        fn=lib.pc_aws_sigv4_post_size if kind==0 else lib.pc_aws_sigv4_post
        result=shim(C.cast(fn,C.c_void_p),vector,kind,fail,stats)
        assert stats[0]==8,(result,list(stats))
        assert stats[1]==stats[2] and stats[3]==0 and stats[4]==0,list(stats)
        for x in b:x.assert_canaries()
        if fail:
            assert result==ALLOCATION,(result,fail,list(stats))
            assert [x.bytes() for x in b]==before
        return result,list(stats),b,before
    faults=0
    for kind in (0,1):
        result,stats,_,_=invoke(BASE,kind,0)
        assert stats[1]==8 and stats[2]==8
        assert result==(len(reference(BASE)["arena"]) if kind==0 else 0)
        for fail in range(1,9):invoke(BASE,kind,fail);faults+=1
    result,stats,b,before=invoke(dict(BASE,secret="bad key"),1,0)
    assert result==INVALID and [x.bytes() for x in b]==before
    result,stats,b,before=invoke(BASE,1,0,output=1)
    assert result==SMALL and [x.bytes() for x in b]==before
    print(json.dumps(dict(status="PASS",fault_cases=faults,dirty_frees=0)))
if __name__=="__main__":
    if sys.argv[1:]==["--allocation-probe"]:allocation_probe()
    else:unittest.main()
