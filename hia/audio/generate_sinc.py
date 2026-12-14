#!/usr/bin/env python3
"""Author bounded native sinc math and streaming kernels."""
from __future__ import annotations

import argparse
from fractions import Fraction
import importlib.util
import math
from pathlib import Path
import re
import struct

HERE = Path(__file__).resolve().parent
HIA = HERE.parent


def bits(value):
    return struct.unpack("<Q", struct.pack("<d", value))[0]


def polynomial(sine):
    last = 9 if sine else 10
    name = "pc_sinc_sin_reduced" if sine else "pc_sinc_cos_reduced"
    lines = ["fn " + name + "(x:u64) -> (u64) effects(read,write,trap) entry(entry)",
             "block entry(x:u64)",
             '  z:u64 = call(x,x) {"function":"pc_f64_mul"}']
    for index in range(last, 0, -1):
        degree = 2 * index + 1 if sine else 2 * index
        coefficient = float(Fraction((-1) ** index, math.factorial(degree)))
        lines.append('  c%d:u64 = const() {"value":%d}' % (index, bits(coefficient)))
        if index != last:
            lines.append('  m%d:u64 = call(z,p%d) {"function":"pc_f64_mul"}' % (index, index + 1))
            lines.append('  p%d:u64 = call(c%d,m%d) {"function":"pc_f64_add"}' % (index, index, index))
        else:
            lines.append("  p%d:u64 = bit.or(c%d,c%d)" % (index, index, index))
    if sine:
        lines += ['  xz:u64 = call(x,z) {"function":"pc_f64_mul"}',
                  '  correction:u64 = call(xz,p1) {"function":"pc_f64_mul"}',
                  '  result:u64 = call(x,correction) {"function":"pc_f64_add"}']
    else:
        lines += ['  one:u64 = const() {"value":%d}' % bits(1.0),
                  '  correction:u64 = call(z,p1) {"function":"pc_f64_mul"}',
                  '  result:u64 = call(one,correction) {"function":"pc_f64_add"}']
    return "\n".join(lines + ["  ret(result)", "end", ""])


def authored(name):
    source = (HERE / (name + ".hia.in")).read_text()
    if name == "sinc_math":
        source += "\n" + polynomial(True) + "\n" + polynomial(False)
    return source


def generate(name):
    template = authored(name)
    dependencies = (HIA / "numeric/float64_ops.hia").read_text()
    if name == "sinc":
        dependencies += "\n" + authored("sinc_math")
    signatures = {m.group(1): m.group(2).split(",") for m in re.finditer(
        r"^fn (\w+)\([^\n]*?\) -> \(([^)]*)\)", dependencies + "\n" + template, re.M)}
    spec = importlib.util.spec_from_file_location("sinc_author", HIA / "turns/generate_start_full.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return ("hia-asm.v1 hepta.hia.program.v8 pipecat_" + name + "\n\n"
            + module.normalize(template, signatures).rstrip() + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--module", choices=["math", "sinc", "all"], default="all")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    names = ["sinc_math", "sinc"] if args.module == "all" else ["sinc_math" if args.module == "math" else "sinc"]
    for name in names:
        source = generate(name)
        path = HERE / (name + ".hia")
        if args.check:
            if path.read_text() != source:
                raise SystemExit("native sinc source is stale: " + name)
        else:
            path.write_text(source)


if __name__ == "__main__":
    main()
