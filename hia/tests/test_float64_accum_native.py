"""Exact native binary64 addition versus frozen HIA and independent hardware."""
from __future__ import annotations
import argparse
import ctypes as C
import itertools
import json
import os
from pathlib import Path
import struct
import unittest
from native import Buffer,load_module
from build_float64_accum_oracle import load as load_oracle
from float64_accum_cases import (SIGN,FRAC,INF,QNAN,bits,number,canonical,special_pairs,
    all_exponent_pairs,alignment_pairs,cancellation_pairs,rounding_pairs,random_pairs,audio_chains)
REQUIRE_ORACLE=False

class Float64AccumNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("numeric/float64_accum")
        cls.fast=cls.lib.pc_f64_add_fast
        cls.previous=cls.lib.pc_f64_add
        path=os.environ.get("PIPECAT_FLOAT64_ACCUM_ORACLE")
        if REQUIRE_ORACLE and not path:raise RuntimeError("--require-oracle needs PIPECAT_FLOAT64_ACCUM_ORACLE")
        cls.oracle=load_oracle(path) if path else None
        cls.pointers=[C.cast(fn,C.c_void_p) for fn in (cls.fast,cls.previous)]
        cls.categories={};cls.old_hia_pairs=cls.rust_hardware_pairs=cls.python_hardware_pairs=0
        if cls.oracle:
            mxcsr=cls.oracle.oracle_accum_mxcsr()
            if mxcsr&0xe040 or mxcsr&0x1f80!=0x1f80:
                raise RuntimeError("hardware oracle needs nearest-even, no FTZ/DAZ, masked FP exceptions")
        probes=[(1,1,2),(1<<52,1,(1<<52)+1),
                (bits(1.0),bits(2.0**-53),bits(1.0)),
                (bits(1.0)+1,bits(2.0**-53),bits(1.0)+2),
                (SIGN,SIGN,SIGN),(bits(1.0),SIGN|bits(1.0),0)]
        for a,b,expected in probes:
            if bits(number(a)+number(b))!=expected:raise RuntimeError("Python binary64 environment mismatch")
            if cls.oracle and canonical(cls.oracle.oracle_accum(a,b))!=expected:
                raise RuntimeError("Rust binary64 environment mismatch")

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(float64_accum_old_hia_pairs=cls.old_hia_pairs,
            rust_hardware_pairs=cls.rust_hardware_pairs,python_hardware_pairs=cls.python_hardware_pairs,
            categories=cls.categories,live_rust=cls.oracle is not None),sort_keys=True),flush=True)

    def report(self,status,buffer):
        buffer.assert_canaries()
        if status:
            row=struct.unpack("<8Q",buffer.bytes())
            self.fail(dict(status=row[0],index=row[1],left=hex(row[2]),right=hex(row[3]),
                actual=hex(row[4]),previous=hex(row[5]),hardware_raw=hex(row[6]),expected=hex(row[7])))
        self.assertEqual(buffer.bytes(),bytes([0xa5])*64)

    def check_python(self,pairs):
        count=0
        for a,b in pairs:
            actual=self.fast(a,b);previous=self.previous(a,b)
            raw=bits(number(a)+number(b));expected=canonical(raw)
            if actual!=previous or actual!=expected:
                self.fail(dict(left=hex(a),right=hex(b),actual=hex(actual),
                    previous=hex(previous),hardware_raw=hex(raw),expected=hex(expected)))
            count+=1
        type(self).old_hia_pairs+=count;type(self).python_hardware_pairs+=count
        return count

    def check_pairs(self,name,pairs):
        iterator=iter(pairs);count=0
        while True:
            rows=list(itertools.islice(iterator,8192))
            if not rows:break
            if self.oracle:
                left=(C.c_uint64*len(rows))(*(r[0] for r in rows))
                right=(C.c_uint64*len(rows))(*(r[1] for r in rows))
                before=(bytes(left),bytes(right))
                report=Buffer(64,fill=0xa5)
                status=self.oracle.oracle_accum_batch(left,right,len(rows),*self.pointers,report.ptr)
                self.report(status,report);self.assertEqual((bytes(left),bytes(right)),before)
                type(self).old_hia_pairs+=len(rows);type(self).rust_hardware_pairs+=len(rows)
            else:self.check_python(rows)
            count+=len(rows)
        self.assertGreater(count,0)
        type(self).categories[name]=count

    def test_01_scalar_abi_and_direct_machine_code(self):
        signature=self.lib.hia_receipt["signatures"]["pc_f64_add_fast"]
        self.assertEqual(signature,dict(borrowed=False,params=["u64","u64"],returns=["u64"]))
        claims=self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for name in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
            self.assertFalse(claims[name])
        # A Core call to the existing arithmetic helper is not a codegen fallback.
        source=Path(__file__).resolve().parents[1]/"numeric/float64_accum.hia"
        self.assertEqual(sum(line.startswith("fn ") for line in source.read_text().splitlines()),1)

    def test_02_special_values_signed_zero_and_all_2048_exponents(self):
        self.check_pairs("special",special_pairs())
        self.check_pairs("all_exponents",all_exponent_pairs())
        self.assertEqual(self.fast(SIGN,SIGN),SIGN)
        self.assertEqual(self.fast(0,SIGN),0)
        for raw in (INF+1,INF+FRAC,SIGN|INF|1,SIGN|INF|(1<<51)):
            self.assertEqual(self.fast(raw,SIGN),QNAN)
            self.assertEqual(self.fast(SIGN,raw),QNAN)
        self.assertEqual(self.fast(INF,INF|SIGN),QNAN)

    def test_03_alignment_guard_round_sticky_and_distances(self):
        self.check_pairs("alignment",alignment_pairs())

    def test_04_cancellation_all_normal_exponents_and_normalization_depths(self):
        self.check_pairs("cancellation",cancellation_pairs())

    def test_05_half_ulp_ties_carries_overflow_and_underflow_edges(self):
        self.check_pairs("rounding",rounding_pairs())
        edges=[]
        for a in range((1<<52)-32,(1<<52)+33):
            for b in range(1,65):
                edges.extend(((a,b|SIGN),(a|SIGN,b),(a|SIGN,b|SIGN),(a,b)))
        for exponent in range(1,55):
            a=exponent<<52
            for distance in (1,2,3,7,15,31,63,127,255,511,1023,2047,4095):
                b=max(0,a-distance)
                edges.extend(((a,b|SIGN),(a|SIGN,b),(b|SIGN,a),(b,a|SIGN)))
        self.check_pairs("underflow_edges",edges)

    def test_06_raw_correlated_and_independent_python_hardware(self):
        self.check_pairs("random",random_pairs())
        self.check_python(random_pairs(16384,0x505954484f4e))

    def test_07_audio_accumulation_sequences(self):
        count=chains=0
        for initial,terms in audio_chains():
            if self.oracle:
                array=(C.c_uint64*len(terms))(*terms);before=bytes(array)
                report=Buffer(64,fill=0xa5);output=Buffer(8,fill=0x9b)
                status=self.oracle.oracle_accum_chain(array,len(terms),initial,*self.pointers,report.ptr,output.ptr)
                self.report(status,report);self.assertEqual(bytes(array),before)
                output.assert_canaries()
                value=struct.unpack("<Q",output.bytes())[0]
                expected=initial
                for term in terms:expected=canonical(bits(number(expected)+number(term)))
                self.assertEqual(value,expected)
                type(self).old_hia_pairs+=len(terms);type(self).rust_hardware_pairs+=len(terms)
                type(self).python_hardware_pairs+=len(terms)
            else:
                value=initial
                for term in terms:
                    self.check_python([(value,term)])
                    value=self.fast(value,term)
            count+=len(terms);chains+=1
        self.assertEqual(chains,256)
        self.assertEqual(count,167744)
        type(self).categories["audio_chain_terms"]=count
        type(self).categories["audio_chains"]=chains

if __name__=="__main__":
    parser=argparse.ArgumentParser(add_help=False)
    parser.add_argument("--require-oracle",action="store_true")
    args,remaining=parser.parse_known_args();REQUIRE_ORACLE=args.require_oracle
    unittest.main(argv=[__file__,*remaining])
