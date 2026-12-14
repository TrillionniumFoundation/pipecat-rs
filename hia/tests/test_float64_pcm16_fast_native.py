"""Compact exact PCM16 multiplication versus both frozen HIA paths and hardware."""
from __future__ import annotations
import argparse
import ctypes as C
import json
import os
from pathlib import Path
import unittest
from native import Buffer,load_module
from build_float64_pcm16_fast_oracle import load as load_oracle
from float64_pcm16_cases import (SIGN,FRAC,QNAN,bits,number,canonical,representative_weights,
    all_exponent_pairs,random_pairs,rounding_pairs,rounding_categories)
HERE=Path(__file__).resolve().parent
REQUIRE_ORACLE=False

class Float64Pcm16FastNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module('numeric/float64_pcm16_fast')
        oracle=os.environ.get('PIPECAT_FLOAT64_PCM16_FAST_ORACLE')
        if REQUIRE_ORACLE and not oracle:raise RuntimeError('--require-oracle requires PIPECAT_FLOAT64_PCM16_FAST_ORACLE')
        cls.oracle=load_oracle(oracle) if oracle else None
        cls.fast=cls.lib.pc_f64_mul_i16_fast;cls.previous=cls.lib.pc_f64_mul_i16
        cls.convert=cls.lib.pc_f64_from_i64;cls.multiply=cls.lib.pc_f64_mul
        cls.function_pointers=[C.cast(fn,C.c_void_p) for fn in (cls.fast,cls.previous,cls.convert,cls.multiply)]
        cls.old_hia_pairs=cls.python_hardware_pairs=cls.rust_hardware_pairs=0
        # These directed observations reject the non-RNE/FTZ/DAZ environments
        # that would invalidate a hardware reference. Production HIA is integer.
        checks=[(1,1,1),(0x0010000000000000,1,0x0010000000000000),
            (0x3ff0000000000001,3,0x4008000000000002),
            (0x3ff0000000000003,3,0x4008000000000004),(SIGN,1,SIGN)]
        for weight,sample,expected in checks:
            if bits(number(weight)*float(sample))!=expected:
                raise RuntimeError('host binary64 environment is not nearest-even with subnormals')
        if cls.oracle:
            mxcsr=cls.oracle.oracle_pcm16_fast_mxcsr()
            if mxcsr&0xe040 or mxcsr&0x1f80!=0x1f80:
                raise RuntimeError('Rust oracle requires RNE, no FTZ/DAZ, and masked FP exceptions')

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(float64_pcm16_fast_old_specialized_pairs=cls.old_hia_pairs,
            old_composition_pairs=cls.old_hia_pairs,
            python_hardware_pairs=cls.python_hardware_pairs,rust_hardware_pairs=cls.rust_hardware_pairs,
            exhaustive_weights=len(representative_weights()),
            exhaustive_pcm_pairs=65536*len(representative_weights()),
            directed_rounding_categories=rounding_categories(rounding_pairs()))))

    def check_python(self,pairs):
        fast,previous,convert,multiply=self.fast,self.previous,self.convert,self.multiply
        count=0
        for weight,sample in pairs:
            actual=fast(weight,sample);old=previous(weight,sample);composition=multiply(weight,convert(sample))
            raw=bits(number(weight)*float(sample));expected=canonical(raw)
            if actual!=old or actual!=composition or actual!=expected:
                self.fail(dict(weight=hex(weight),sample=sample,actual=hex(actual),
                    old_specialized=hex(old),old_composition=hex(composition),hardware_raw=hex(raw),expected=hex(expected)))
            count+=1
        type(self).old_hia_pairs+=count;type(self).python_hardware_pairs+=count

    def report_buffer(self):
        report=Buffer(72,fill=0xA5)
        self.assertEqual(report.ptr.value%8,0)
        return report

    def check_report(self,status,report):
        report.assert_canaries()
        if status:
            values=(C.c_uint64*9).from_address(report.ptr.value)
            self.fail(dict(status=values[0],index=values[1],weight=hex(values[2]),
                sample=C.c_int16(values[3]).value,actual=hex(values[4]),previous=hex(values[5]),
                old_composition=hex(values[6]),hardware_raw=hex(values[7]),expected=hex(values[8])))
        self.assertEqual(report.bytes(),b'\xA5'*72)

    def check_pairs(self,pairs):
        if not self.oracle:
            self.check_python(pairs);return
        rows=list(pairs)
        weights=(C.c_uint64*len(rows))(*(x[0] for x in rows))
        samples=(C.c_int16*len(rows))(*(x[1] for x in rows))
        before_w,before_s=bytes(weights),bytes(samples)
        report=self.report_buffer()
        status=self.oracle.oracle_pcm16_fast_batch(weights,samples,len(rows),*self.function_pointers,report.ptr)
        self.check_report(status,report)
        self.assertEqual(bytes(weights),before_w);self.assertEqual(bytes(samples),before_s)
        type(self).old_hia_pairs+=len(rows);type(self).rust_hardware_pairs+=len(rows)

    def test_01_scalar_abi_single_function_and_direct_native(self):
        signature=self.lib.hia_receipt['signatures']['pc_f64_mul_i16_fast']
        self.assertEqual(signature['params'],['u64','i16'])
        self.assertEqual(signature['returns'],['u64']);self.assertFalse(signature['borrowed'])
        path=HERE.parent/'numeric/float64_pcm16_fast.hia'
        self.assertEqual(sum(line.startswith('fn ') for line in path.read_text().splitlines()),1)
        artifact=self.lib.hia_receipt['artifacts']['shared']
        for key in ('c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used','fallback_used'):
            self.assertFalse(artifact['claims'][key])
        self.assertTrue(artifact['claims']['direct_machine_code'])
        self.assertEqual(set(artifact['binary_inventory']['unresolved_imports']),{'abort'})

    def test_02_every_pcm16_value_for_representative_weights(self):
        for weight in representative_weights():
            if self.oracle:
                report=self.report_buffer()
                status=self.oracle.oracle_pcm16_fast_exhaustive(weight,*self.function_pointers,report.ptr)
                self.check_report(status,report)
                type(self).old_hia_pairs+=65536;type(self).rust_hardware_pairs+=65536
            else:
                self.check_python((weight,sample) for sample in range(-32768,32768))

    def test_03_all_encoded_exponents_and_special_values(self):
        self.check_pairs(all_exponent_pairs())

    def test_04_random_raw_binary64_and_pcm16_pairs(self):
        self.check_pairs(random_pairs())

    def test_05_half_ulp_normalization_and_69_bit_carries(self):
        rows=rounding_pairs();coverage=rounding_categories(rows)
        for name,count in coverage.items():self.assertGreater(count,0,name)
        self.check_pairs(rows)

    def test_06_python_hardware_reference_independent_of_rust(self):
        self.check_python(random_pairs(8192,0x50595448))
        self.check_python(rounding_pairs()[::31])

    def test_07_zero_preserves_full_special_value_contract(self):
        self.check_pairs((sign|(exponent<<52)|fraction,0)
            for exponent in range(2048) for fraction in (0,1,FRAC) for sign in (0,SIGN))
        for weight in (0x3ff0000000000000,0x0010000000000001,0x7fefffffffffffff):
            self.assertEqual(self.fast(weight,0),0)
            self.assertEqual(self.fast(weight|SIGN,0),SIGN)
        for weight in (0x7ff0000000000000,0xfff0000000000000,0x7ff0000000000001,0xfff8000000001234):
            self.assertEqual(self.fast(weight,0),QNAN)

if __name__=='__main__':
    parser=argparse.ArgumentParser(add_help=False);parser.add_argument('--require-oracle',action='store_true')
    args,remaining=parser.parse_known_args();REQUIRE_ORACLE=args.require_oracle
    unittest.main(argv=[__file__,*remaining])
