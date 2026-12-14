"""Inputs for PCM16 multiplication qualification; no production result evaluator."""
from __future__ import annotations
import random
import struct
SIGN=1<<63
FRAC=(1<<52)-1
QNAN=0x7ff8000000000000

def bits(value):return struct.unpack('<Q',struct.pack('<d',value))[0]
def number(value):return struct.unpack('<d',struct.pack('<Q',value))[0]
def canonical(value):
    return QNAN if value&0x7ff0000000000000==0x7ff0000000000000 and value&FRAC else value

def representative_weights():
    result=set()
    for exponent in (1,2,1000,1022,1023,1024,2029,2030,2031,2045,2046):
        for fraction in (0,1,FRAC):
            for sign in (0,SIGN):result.add(sign|(exponent<<52)|fraction)
    for value in (0,1,1<<51,FRAC,0x7ff0000000000000,QNAN,0x7ff0000000000001,0x7ff8fedcba987654):
        result.add(value);result.add(value|SIGN)
    for value in (bits(1/3),bits(0.7),0x3ff5555555555555):
        result.add(value);result.add(value|SIGN)
    return sorted(result)

def all_exponent_pairs():
    rng=random.Random(0x50434D45)
    for exponent in range(2048):
        for fraction in (0,FRAC,rng.getrandbits(52)):
            for sign in (0,SIGN):
                for sample in (-32768,-32767,-1,0,1,2,3,32767):
                    yield sign|(exponent<<52)|fraction,sample

def random_pairs(count=100000,seed=0x50434D31):
    rng=random.Random(seed)
    for _ in range(count):yield rng.getrandbits(64),rng.randrange(-32768,32768)

def rounding_pairs():
    """Construct exact halfway, normalization, and split-limb-carry inputs.

    Integer products select interesting inputs only. Expected results come from
    Rust/Python hardware binary64 and the already-frozen HIA implementation.
    """
    cases=set()
    samples=set((1,2,3,5,7,15,31,63,127,255,511,1023,4095,8191,16383,16385,32767,32768))
    for k in range(1,16):samples.update((1<<k,(1<<k)-1,min(32768,(1<<k)+1)))
    for sample in samples:
        shift=sample.bit_length()-1
        mantissas={(1<<52),(1<<52)+1,(1<<53)-1,(1<<53)-2}
        if shift:
            for offset in range(4):mantissas.add((1<<52)+(1<<(shift-1))+(offset<<shift))
        threshold=(1<<(53+shift))//sample
        for offset in range(-3,4):
            if 1<<52<=threshold+offset<1<<53:mantissas.add(threshold+offset)
        # Choose a high limb immediately below a carry boundary and a maximal
        # low limb, so reconstructing the exact 69-bit product needs the carry.
        scale=15-shift;normalized=sample<<scale
        for quotient in range(8,33):
            high=((quotient<<32)-1)//normalized
            if 1<<20<=high<1<<21:mantissas.add((high<<32)|0xffffffff)
        for mantissa in mantissas:
            for exponent in (1,2,1023,2030,2031,2046):
                for sign in (0,SIGN):
                    weight=sign|(exponent<<52)|(mantissa&FRAC)
                    cases.add((weight,-sample))
                    if sample<32768:cases.add((weight,sample))
    return sorted(cases)

def rounding_categories(pairs):
    counts={key:0 for key in ('half_even','half_odd','rounding_carry','low_limb_carry','high_69th_bit')}
    for weight,sample in pairs:
        exponent=(weight>>52)&2047
        if sample==0 or not 1<=exponent<=2030:continue
        magnitude=abs(sample);mantissa=(weight&FRAC)|(1<<52)
        product=mantissa*magnitude;shift=product.bit_length()-53
        if shift:
            quotient,remainder=divmod(product,1<<shift);half=1<<(shift-1)
            if remainder==half:counts['half_odd' if quotient&1 else 'half_even']+=1
            rounded=quotient+int(remainder>half or (remainder==half and quotient&1))
            if rounded==1<<53:counts['rounding_carry']+=1
        normalized=magnitude<<(15-(magnitude.bit_length()-1))
        a=(mantissa&0xffffffff)*normalized;b=(mantissa>>32)*normalized
        if a+((b<<32)&((1<<64)-1))>=1<<64:counts['low_limb_carry']+=1
        if (mantissa*normalized).bit_length()==69:counts['high_69th_bit']+=1
    return counts

def benchmark_pairs(workload,count=2048):
    rng=random.Random({'audio':0x41554449,'wide_normal':0x57494445,'fallback':0x46414C4C}[workload])
    result=[]
    for i in range(count):
        if workload=='audio':exponent=rng.randrange(990,1024)
        elif workload=='wide_normal':exponent=rng.randrange(1,2031)
        else:exponent=rng.choice([0,*range(2031,2048)])
        fraction=rng.getrandbits(52)
        if workload=='fallback' and i%4==0:fraction=0
        weight=(rng.randrange(2)<<63)|(exponent<<52)|fraction
        sample=0 if i%64==0 else rng.randrange(-32768,32768)
        result.append((weight,sample))
    return result
