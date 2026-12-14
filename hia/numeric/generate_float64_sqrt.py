#!/usr/bin/env python3
"""Normalize explicit integer square-root HIA into the pinned SSA form."""
import argparse
import importlib.util
from pathlib import Path
import re
HERE=Path(__file__).resolve().parent
HIA=HERE.parent
def generate():
    source=(HERE/"float64_sqrt.hia.in").read_text()
    dependencies=(HERE/"float64_ops.hia").read_text()
    signatures={m.group(1):m.group(2).split(",") for m in re.finditer(
        r"^fn (\w+)\([^\n]*?\) -> \(([^)]*)\)",dependencies+"\n"+source,re.M)}
    spec=importlib.util.spec_from_file_location("sqrt_ssa",HIA/"turns/generate_start_full.py")
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return "hia-asm.v1 hepta.hia.program.v8 pipecat_float64_sqrt\n\n"+module.normalize(source,signatures).rstrip()+"\n"
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--check",action="store_true")
    args=p.parse_args();source=generate();target=HERE/"float64_sqrt.hia"
    if args.check:
        if target.read_text()!=source:raise SystemExit("sqrt generated source differs")
    else:target.write_text(source)
if __name__=="__main__":main()
