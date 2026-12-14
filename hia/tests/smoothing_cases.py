"""Deterministic input bits for original exponential-smoothing observations."""
import random
import struct

def bits(x):
    return struct.unpack("<Q", struct.pack("<d", x))[0]

def canonical(value):
    return 0x7ff8000000000000 if value & 0x7fffffffffffffff > 0x7ff0000000000000 else value

def cases():
    positive = [0, 1, 2, 0x000fffffffffffff, 0x0010000000000000,
                0x3fe0000000000000, 0x3fefffffffffffff, 0x3ff0000000000000,
                0x3ff0000000000001, 0x4000000000000000, 0x7fefffffffffffff,
                0x7ff0000000000000, 0x7ff0000000000001, 0x7ff8000000000000]
    edge = positive + [x | (1 << 63) for x in positive]
    for value in edge:
        for previous in edge:
            for factor in edge:
                yield value, previous, factor
    rng = random.Random(0x534D4F4F5448)
    for _ in range(8192):
        yield tuple(rng.getrandbits(64) for _ in range(3))
    for _ in range(8192):
        yield bits(rng.uniform(-100000, 100000)), bits(rng.uniform(-100000, 100000)), bits(rng.uniform(-2, 3))
    for exponent in range(-1074, 1024, 17):
        x = bits(2.0 ** exponent)
        for a in (x, x | (1 << 63)):
            for b in (a, a ^ (1 << 63), 0, 1 << 63):
                for f in (0, 1 << 63, bits(1.0), bits(-1.0), bits(0.5)):
                    yield a, b, f
