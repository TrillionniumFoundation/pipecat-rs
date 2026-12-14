"""Deterministic test inputs; this module is never part of the HIA runtime."""
from __future__ import annotations
import random
import struct
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
LEGACY=ROOT/"rust/crates/pipecat-audio/tests/fixtures/onset-reference.bin"
def bits(value):return struct.unpack("<Q",struct.pack("<d",value))[0]
def pcm(values):return b"".join(struct.pack("<h",value) for value in values)
def legacy_cases():
    raw=LEGACY.read_bytes();index=0
    while raw:
        rate,channels,length,expected=struct.unpack_from("<IHIq",raw)
        yield dict(id="numpy-"+str(index),mode="default",rate=rate,channels=channels,
                   raw=raw[18:18+length],legacy_expected=None if expected<0 else expected)
        raw=raw[18+length:];index+=1
def detection_cases():
    yield from legacy_cases()
    rates=[1,49,50,51,99,100,149,150,199,250,499,500,501,999,1000,1499,1500,1501,
           7999,8000,8001,11025,16000,44100,48000,96000]
    for i,rate in enumerate(rates):
        frame=max(1,round(rate/100));hop=max(1,round(rate/1000));channels=1+i%3
        n=frame+hop*65
        values=[(-500 if j%2 else 500) for j in range(n) for _ in range(channels)]
        yield dict(id="default-rate-"+str(rate),mode="default",rate=rate,channels=channels,raw=pcm(values))
    for amplitude in (0,1,300,327,328,329,500,16000,32767):
        for prefix in (0,321):
            values=[0]*prefix+[amplitude if j%2 else -amplitude for j in range(1120)]
            yield dict(id=f"default-threshold-{amplitude}-{prefix}",mode="default",
                       rate=16000,channels=1,raw=pcm(values))
    yield dict(id="default-dc",mode="default",rate=16000,channels=1,raw=pcm([21001]*1600))
    yield dict(id="default-cancel-stereo",mode="default",rate=16000,channels=2,
               raw=pcm([value for _ in range(1600) for value in (16000,-16000)]))
    for i,(rate,channels,raw) in enumerate(((0,0,b"\xff"),(0,65535,b"\xff"*17),(16000,0,b""),
        (16000,32768,b""),(16000,65535,b""),(16000,1,b""),(16000,3,b"\x01"*5),
        (0xffffffff,1,b"\x00"*100),(16000,32767,b"\x00"*65534))):
        yield dict(id="admission-"+str(i),mode="default",rate=rate,channels=channels,raw=raw)
    rng=random.Random(7143102)
    for i in range(96):
        channels=rng.choice([1,2,3,4,7]);n=rng.randrange(0,110)
        frame=rng.choice([1,2,3,4,7,8,15,16,31]);hop=rng.choice([1,2,3,7,12])
        minimum=rng.choice([1,2,4,8]);threshold=rng.choice([-10000.0,-80.0,-40.0,-20.0,-6.0,0.0,20.0,10000.0])
        amplitude=rng.choice([1,2,327,328,8192,32767])
        values=[rng.randrange(-amplitude,amplitude+1) for _ in range(n*channels)]
        yield dict(id="config-random-"+str(i),mode="config",rate=1000,channels=channels,
                   raw=pcm(values),frame=frame,hop=hop,minimum=minimum,threshold_bits=bits(threshold))
    for frame in (2,3,4,5,8,15,16,31):
        for hop in (1,2,7):
            values=[0]*11+[8192,-8192]*13+[0]*7+[8192,-8192]*17+[0]*3
            yield dict(id=f"edge-run-{frame}-{hop}",mode="prepared",rate=16000,channels=1,
                raw=pcm(values),frame=frame,hop=hop,minimum=3,gate_bits=bits(0.2))
    for gate in (bits(0.25)-1,bits(0.25),bits(0.25)+1):
        yield dict(id="strict-gate-"+str(gate),mode="prepared",rate=16000,channels=1,
            raw=pcm([8192,-8192]*8),frame=2,hop=1,minimum=1,gate_bits=gate)
    f32=struct.unpack("<f",struct.pack("<f",983/3))[0]/32768.0
    for gate in (bits(f32)-1,bits(f32),bits(f32)+1):
        yield dict(id="f32-gate-"+str(gate),mode="prepared",rate=16000,channels=3,
            raw=pcm([x for _ in range(8) for x in (327,328,328,-327,-328,-328)]),
            frame=2,hop=1,minimum=1,gate_bits=gate)
    for frame in (1,2,3,4,7):
        values=pcm([32767,0,0,-32768,32767,0,0])
        yield dict(id="short-edge-"+str(frame),mode="prepared",rate=1,channels=1,raw=values,
                   frame=frame,hop=1,minimum=1,gate_bits=bits(0.4))
    for tail in (b"",b"\x01",b"\x01\x02",b"\x01\x02\x03"):
        yield dict(id="partial-stereo-"+tail.hex(),mode="prepared",rate=16000,channels=2,
            raw=pcm([327,328,-327,-328]*20)+tail,frame=3,hop=2,minimum=2,gate_bits=bits(0.001))
def normalization_cases():
    yield "all-pcm16",1,pcm(range(-32768,32768))
    rng=random.Random(23104983)
    for channels in (2,3,5,7,16,31):
        yield "random-"+str(channels),channels,pcm(rng.randrange(-32768,32768) for _ in range(1024*channels))
    for decrement in (1,3):
        positive=[32767]*1024;positive[0]-=decrement
        negative=[-v for v in positive]
        yield "f32-tie-"+str(decrement),1024,pcm(positive+negative)
    yield "channels-max-positive",32767,pcm([32767]*32766+[32766])
    yield "channels-max-negative",32767,pcm([-32768]*32767)
def configuration_rates():
    selected=set(range(5001))
    for base in (100000,10000000,0x7ffff000,0xffffe000):
        for offset in range(0,1501,25):
            if base+offset<=0xffffffff:selected.add(base+offset)
    rng=random.Random(940127)
    selected.update(rng.randrange(1<<32) for _ in range(1500))
    selected.add(0xffffffff)
    return sorted(selected)
